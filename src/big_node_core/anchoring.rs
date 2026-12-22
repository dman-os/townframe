//! Hosting-specific administrative methods. The endpoint router authenticates
//! the caller; the private store rechecks spending authority on every call.
mod runtime;
use crate::peers::NodeTicket;
use crate::peers::Peers;
use crate::peers::decode_contact_card;
use big_cabinet::keyline_drawers::anchoring::Error;
use big_cabinet::keyline_drawers::anchoring::Intent;
use big_cabinet::keyline_drawers::anchoring::Sponsorship;
use big_cabinet::keyline_drawers::anchoring::Store;
use big_cabinet_core::anchoring::AnchoringError;
use big_cabinet_core::anchoring::AnchoringMessage;
use big_cabinet_core::anchoring::AnchoringProtocol;
use big_cabinet_core::anchoring::CompleteAnchoring;
use big_cabinet_core::anchoring::Outcome;
use big_cabinet_core::anchoring::RequestAnchoring;
use big_cabinet_core::anchoring::Reservation;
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

pub fn now_ms() -> i64 {
    Timestamp::now().as_millisecond()
}

enum Call {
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
service_utils_rs::bind_service_protocol! {
    pub struct AnchorBinding for AnchoringProtocol => AnchoringMessage {
        unary {RequestAnchoring(RequestAnchoring),CompleteAnchoring(CompleteAnchoring)}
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
        <AnchorBinding<_> as ServerBinding<AnchoringProtocol>>::mount(
            router,
            AnchorBinding::new(host),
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
    pub async fn anchor_request(
        &self,
        to: NodeTicket,
        request: RequestAnchoring,
    ) -> Res<Reservation> {
        let wire = big_hive_iroh::session_http(
            self.endpoint.clone(),
            to.addr,
            self.node_ticket().card.id().into(),
            to.card.id().into(),
            256 * 1024,
        );
        Ok(Client::new(wire)
            .call(RequestContext::root(), request)
            .await?)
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
    /// Persist before the first dial. Retrying the same request id resumes this
    /// intent, not a new grant or a second charge.
    pub async fn sponsor(&self, ticket: NodeTicket, request: RequestAnchoring) -> Res<Outcome> {
        let peers = self
            .peers
            .as_ref()
            .ok_or_else(|| eyre::eyre!("network disabled"))?;
        let intent = Intent {
            host: ticket.card.id().to_bytes(),
            contact: ticket.to_string(),
            request: request.clone(),
        };
        let drawers = &self.drawers.drawers;
        eyre::ensure!(
            Timestamp::from_millisecond(request.expires_at_ms).is_ok(),
            "invalid agreement expiry"
        );
        Store::for_drawers(drawers).remember(&intent).await?;
        peers.connect(ticket.clone()).await?;
        let binding = match Sponsorship::load(drawers, &intent).await? {
            Some(binding) if matches!(binding.outcome, Outcome::Expired | Outcome::Withdrawn) => {
                return Ok(binding.outcome);
            }
            Some(binding) if binding.grant_stands(drawers).await => binding,
            _ => {
                let reservation = peers
                    .anchor_request(ticket.clone(), request.clone())
                    .await?;
                eyre::ensure!(reservation.terms == request, "host changed terms");
                if matches!(
                    reservation.outcome,
                    Outcome::Expired | Outcome::Withdrawn | Outcome::Blocked
                ) {
                    return Ok(reservation.outcome);
                }
                self.admit_anchor(ticket.clone(), &request, &reservation)
                    .await?;
                Sponsorship::load(drawers, &intent)
                    .await?
                    .expect("grant follows binding commit")
            }
        };
        let outcome = peers.anchor_complete(ticket, binding.id).await?;
        binding.observe(drawers, &intent, outcome.clone()).await?;
        Ok(outcome)
    }

    pub async fn admit_anchor(
        &self,
        ticket: NodeTicket,
        request: &RequestAnchoring,
        reservation: &Reservation,
    ) -> Res<()> {
        let peers = self
            .peers
            .as_ref()
            .ok_or_else(|| eyre::eyre!("network disabled"))?;
        eyre::ensure!(
            &reservation.terms == request && reservation.deadline > now_ms(),
            "host changed terms or reservation expired"
        );
        let offer = reservation
            .offer
            .as_ref()
            .ok_or_else(|| eyre::eyre!("no current offer"))?;
        eyre::ensure!(
            offer.proof.len() <= 64
                && offer.card.len() <= 16384
                && offer.proof.iter().map(String::len).sum::<usize>() <= 192 * 1024,
            "oversized realm proof"
        );
        Identifier::from_bytes(offer.group.0).map_err(|_| eyre::eyre!("invalid proxy"))?;
        let card = decode_contact_card(&offer.card)?;
        let proof = offer
            .proof
            .iter()
            .map(|event| data_encoding::BASE32_NOPAD.decode(event.to_ascii_uppercase().as_bytes()))
            .collect::<Result<Vec<_>, _>>()?;
        let drawer = self.drawers.drawers.get(request.reference.clone()).await?;
        let local = drawer.acting().device;
        eyre::ensure!(
            local.to_bytes() == request.introducer,
            "wrong introducing realm"
        );
        self.welcome_group(&offer.group, &card, &proof).await?;
        peers.introduce_realm(card.clone()).await?;
        let intent = Intent {
            host: ticket.card.id().to_bytes(),
            contact: ticket.to_string(),
            request: request.clone(),
        };
        let address = big_cabinet_core::dnode::DnodeAddress::iroh(
            iroh_tickets::endpoint::EndpointTicket::from(ticket.addr).to_string(),
        )?;
        Sponsorship::admit(&self.drawers.drawers, &intent, reservation, &card, address).await?;
        Ok(())
    }
}
