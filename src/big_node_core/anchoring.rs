//! Authenticated administrative methods; only an opted-in host mounts them.
mod requester;
mod runtime;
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
pub(crate) use requester::start_requester;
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

pub fn now_ms() -> i64 {
    Timestamp::now().as_millisecond()
}

// The open host admits at most 32 concurrent agreements, each funding at
// least one slot. Enforce the bound on both sides, even with an untrusted peer.
const MAX_HOSTED_DEVICES: usize = 32;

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
            std::time::Duration::from_secs(15),
            Client::new(wire).call(RequestContext::root(), DiscoverHostedDevices {}),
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
    pub async fn anchor_complete(&self, to: NodeTicket, id: [u8; 16]) -> Res<Outcome> {
        let wire = big_hive_iroh::session_http(
            self.endpoint.clone(),
            to.addr,
            self.node_ticket().card.id().into(),
            to.card.id().into(),
            16 * 1024,
        );
        Ok(Client::new(wire)
            .call(RequestContext::root(), CompleteAnchoring { id })
            .await?)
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
