//! Auto-anchor policy: when a node configures a default ciphertext-hosting mother node,
//! every drawer it owns at startup or creates later (except `default_drawer` and the private
//! `big_cabinet.configuration` drawer) gets a durable `Anchorship { status: Requested }`
//! written locally. The existing [`super::requester`] worker drives enrollment and retries.

use std::collections::BTreeSet;
use std::sync::Arc;

use big_cabinet::hive::Hive;
use big_cabinet::keyline_drawers::anchoring::Error as StoreError;
use big_cabinet::keyline_drawers::host::KeylineDrawers;
use big_cabinet_core::anchoring::Limits;
use big_cabinet_core::anchoring::RequestAnchoring;
use big_cabinet_core::anchoring::Side;
use big_cabinet_core::dnode::DnodeAddress;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::views::Standing;
use service_utils_rs::StopToken;
use tokio::sync::broadcast::error::RecvError;
use utils_rs::prelude::Res;

use super::Store;
use super::now_ms;
use crate::peers::DefaultMotherConfig;

/// 30-day term keeps agreements well within `HostLimits::DEFAULT_LIMITS.max_term_ms` (365 days)
/// and avoids clock-skew rejections at admission.
const DEFAULT_AUTO_ANCHOR_TERM_MS: i64 = 30 * 86_400_000;

/// Conservative per-drawer reservation (~256 drawers fit inside `mother-beta`'s 4 GiB total cap).
const DEFAULT_AUTO_ANCHOR_LIMITS: Limits = Limits {
    bytes: 16 * 1024 * 1024,
    objects: 4_000,
    concurrent: 4,
};

struct Worker {
    drawers: Arc<KeylineDrawers>,
    hive: Arc<Hive>,
    store: Store,
    card: keyhive_core::contact_card::ContactCard,
    host: [u8; 32],
    address: DnodeAddress,
    /// Drawers already known to have a requester record for `host` (or a conflicting record).
    known: BTreeSet<DrawerId>,
}

/// Starts the auto-anchor worker for `mother`. Callers must skip starting this when
/// `accept_anchoring` is enabled or when `mother` names this node itself.
pub(crate) fn start_auto_anchor(
    node: &crate::peers::Node<'_>,
    mother: DefaultMotherConfig,
) -> StopToken {
    let host = mother.ticket.card.id().to_bytes();
    let address = DnodeAddress::iroh(
        iroh_tickets::endpoint::EndpointTicket::from(mother.ticket.addr).to_string(),
    )
    .expect("a parsed node ticket produces a valid iroh dnode address");
    let worker = Worker {
        drawers: Arc::clone(node.drawers),
        hive: Arc::clone(node.hive),
        store: Store::for_drawers(node.drawers),
        card: mother.ticket.card,
        host,
        address,
        known: BTreeSet::new(),
    };
    let (stop, tasks) = StopToken::new();
    let cancel = tasks.clone();
    tasks
        .spawn(async move {
            tokio::select! {
                () = cancel.cancelled() => (),
                result = worker.run() => result.unwrap(),
            }
        })
        .expect("new auto-anchor task");
    stop
}

fn request_id_for(drawer: DrawerId) -> [u8; 16] {
    let mut id = [0u8; 16];
    id.copy_from_slice(&drawer.node().0[..16]);
    id
}

impl Worker {
    async fn run(mut self) -> Res<()> {
        let mut listing_moves = self.drawers.listing().subscribe_moves();
        let mut hive_moves = self.hive.moves();
        self.reconcile().await?;
        loop {
            tokio::select! {
                moved = listing_moves.recv() => {
                    match moved {
                        Ok(_) | Err(RecvError::Lagged(_)) => self.reconcile().await?,
                        Err(RecvError::Closed) => break,
                    }
                }
                changed = hive_moves.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    self.reconcile().await?;
                }
            }
        }
        Ok(())
    }

    async fn reconcile(&mut self) -> Res<()> {
        // Avoid catching up the listing or lazily founding `big_cabinet.configuration`
        // when no non-default drawer exists yet.
        let candidates: Vec<_> = self
            .drawers
            .realm_entries()
            .await?
            .into_iter()
            .filter(|entry| {
                !entry.realm_default
                    && entry.lapsed_at.is_none()
                    && !self.known.contains(&entry.realm.drawer)
            })
            .collect();
        if candidates.is_empty() {
            return Ok(());
        }
        self.drawers.listing().catch_up().await?;
        let mut eligible = Vec::new();
        for entry in candidates {
            if self.drawers.standing_in(entry.realm.drawer).await? == Some(Standing::Owner) {
                eligible.push(entry);
            }
        }
        if eligible.is_empty() {
            return Ok(());
        }
        for (_, record) in self.store.records().await? {
            if record.side == Side::Requester && record.counterparty.0 == self.host {
                self.known.insert(record.drawer.drawer);
            }
        }
        for entry in eligible {
            let drawer = entry.realm.drawer;
            if self.known.contains(&drawer) {
                continue;
            }
            let request = RequestAnchoring {
                request: request_id_for(drawer),
                reference: entry.reference(),
                introducer: entry.realm.device.to_bytes(),
                expires_at_ms: now_ms().saturating_add(DEFAULT_AUTO_ANCHOR_TERM_MS),
                limits: DEFAULT_AUTO_ANCHOR_LIMITS,
            };
            match self
                .store
                .request(&self.card, self.address.clone(), request)
                .await
            {
                Ok(()) => {
                    tracing::info!(?drawer, "auto-anchored owned drawer on default mother");
                    self.known.insert(drawer);
                }
                Err(StoreError::Conflict) => {
                    tracing::debug!(
                        ?drawer,
                        "skipping auto-anchor: conflicting record already exists"
                    );
                    self.known.insert(drawer);
                }
                Err(StoreError::Standing | StoreError::Terms) => {
                    tracing::debug!(?drawer, "skipping auto-anchor: drawer not eligible");
                }
                Err(other) => return Err(other.into()),
            }
        }
        Ok(())
    }
}
