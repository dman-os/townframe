//! One restricted device per drawer. Permission to read held history is not
//! permission to spend: the inbound plan controls the former, Hive's budget and
//! the blob permit control the latter.
use big_blobs::InventoryMirrors;
use big_blobs::sync::PinReservation;
use big_hive::Connection;
use keyhive_core::principal::document::id::DocumentId;
use subscriptions::Metadata;

use super::*;
use crate::peers::Direction;

type Objects = BTreeSet<[u8; 32]>;

pub(super) enum Coverage {
    Bootstrap,
    // The saved selection is only a ceiling for serving, never a pull budget.
    // Each session still has to pass both principals' current standing checks.
    Held(Objects),
    Denied,
    Active {
        service: DocId,
        objects: Objects,
        main: DocId,
    },
}

impl Coverage {
    pub(super) fn name(&self) -> &'static str {
        match self {
            Self::Bootstrap => "bootstrap",
            Self::Held(_) => "held",
            Self::Denied => "denied",
            Self::Active { .. } => "active",
        }
    }

    pub(super) fn verified(
        row: &Enrollment,
        service: DocId,
        objects: Objects,
        main: DocId,
    ) -> Self {
        if objects.len() > row.request.limits.objects as usize {
            Self::Held(objects)
        } else {
            Self::Active {
                service,
                objects,
                main,
            }
        }
    }

    pub(super) fn outcome(&self, row: &Enrollment, blocked: bool) -> Outcome {
        if blocked {
            return Outcome::Blocked;
        }
        match self {
            Self::Denied | Self::Held(_) => Outcome::Blocked,
            Self::Active { service, .. } if row.phase == Phase::Active => Outcome::Active {
                id: row.id,
                version: row.version,
                terms: row.request.clone(),
                service: service.clone(),
            },
            _ => Outcome::Pending,
        }
    }

    pub(super) fn reason(&self, row: &Enrollment) -> Option<Reason> {
        let (introducer, objects) = match self {
            Self::Denied => return None,
            Self::Bootstrap => {
                let doc = document_id(&row.request.reference.descriptor).ok()?;
                (
                    Some(row.request.introducer),
                    Objects::from([doc.to_bytes()]),
                )
            }
            Self::Active { objects, .. } | Self::Held(objects) => (None, objects.clone()),
        };
        Some(Reason {
            introducer,
            expires: row.deadline,
            available: true,
            objects,
        })
    }
}

#[derive(Default, PartialEq, Eq)]
struct Funding {
    bytes: u64,
    over: BTreeSet<Key>,
    pins: Option<PinReservation>,
}

pub(super) struct Work {
    pub(super) serving: Arc<ServingNode<Database>>,
    pub(super) offer: PreparedAdmission,
    pub(super) reasons: BTreeMap<Key, (Enrollment, Coverage)>,
    pub(super) metadata: Metadata,
    pub(super) authority: Objects,
    pub(super) budget: Option<watch::Receiver<bool>>,
    funding: Funding,
    inventory: Option<DocId>,
    incoming: BTreeMap<Identifier, Connection>,
    eligible: Vec<Connection>,
    plan: InboundPlan<Connection>,
}

fn documents(keys: &Objects) -> Vec<DocumentId> {
    keys.iter()
        .map(|key| document_id(&DocId::new(*key)).unwrap())
        .collect()
}

impl Work {
    pub(super) fn new(serving: Arc<ServingNode<Database>>, offer: PreparedAdmission) -> Self {
        Self {
            serving,
            offer,
            reasons: BTreeMap::new(),
            metadata: Metadata::default(),
            authority: Objects::new(),
            budget: None,
            funding: Funding::default(),
            inventory: None,
            incoming: BTreeMap::new(),
            eligible: Vec::new(),
            plan: InboundPlan::default(),
        }
    }

    pub(super) fn local(&self) -> Identifier {
        self.serving.individual().into()
    }

    fn blocked(&self) -> bool {
        self.budget.as_ref().is_some_and(|rx| *rx.borrow())
    }

    pub(super) fn outcome(&self, row: &Enrollment) -> Outcome {
        let id = key(row);
        match self.reasons.get(&id) {
            Some((current, coverage)) if current == row => {
                coverage.outcome(row, self.blocked() || self.funding.over.contains(&id))
            }
            _ => Outcome::Pending,
        }
    }

    pub(super) fn incoming(&mut self, pairs: &crate::peers::LivePairs) -> bool {
        let local = self.local();
        let next: BTreeMap<_, _> = pairs
            .iter()
            .filter(|((ours, _), (direction, session))| {
                *ours == local && *direction == Direction::Incoming && !session.is_closed()
            })
            .map(|(&(_, peer), (_, session))| (peer, session.clone()))
            .collect();
        if self.incoming == next {
            return false;
        }
        self.incoming = next;
        true
    }

    fn scope(&self) -> Vec<DocumentId> {
        let mut objects = Objects::new();
        for (row, coverage) in self.reasons.values() {
            match coverage {
                Coverage::Active { objects: docs, .. } => objects.extend(docs),
                Coverage::Bootstrap => {
                    if let Ok(doc) = document_id(&row.request.reference.descriptor) {
                        objects.insert(doc.to_bytes());
                    }
                }
                Coverage::Denied | Coverage::Held(_) => {}
            }
        }
        documents(&objects)
    }

    async fn funding(&self, mirrors: &InventoryMirrors) -> Funding {
        let mut next = Funding::default();
        for (&id, (row, coverage)) in &self.reasons {
            let limits = row.request.limits;
            match coverage {
                // Never let a bootstrap reservation enlarge active terms.
                Coverage::Bootstrap if self.inventory.is_none() => {
                    next.bytes = next.bytes.max(limits.bytes)
                }
                Coverage::Active { objects, main, .. } => {
                    // Reserve a whole manifest against a single agreement. Do
                    // not mix one caller's object cap with another's byte cap.
                    let Some(pins) = mirrors
                        .pin_reservation(main, limits.objects - objects.len() as u32, limits.bytes)
                        .await
                        .unwrap()
                    else {
                        next.over.insert(id);
                        continue;
                    };
                    let bytes = limits.bytes - pins.bytes();
                    if next.pins.is_none() || bytes > next.bytes {
                        next.pins = Some(pins);
                        next.bytes = bytes;
                    }
                }
                _ => {}
            }
        }
        next
    }

    async fn inventory(&mut self, mirrors: &InventoryMirrors, next: Option<DocId>) {
        if self.inventory == next {
            return;
        }
        let owner = format!("anchor:{}", self.local());
        if let Some(previous) = self.inventory.take() {
            mirrors
                .deselect_inventory(previous, owner.clone())
                .await
                .unwrap();
        }
        if let Some(main) = next {
            mirrors.select_inventory(main.clone(), owner).await.unwrap();
            self.inventory = Some(main);
        }
    }

    pub(super) async fn close(&mut self, mirrors: &InventoryMirrors) {
        mirrors.permit_mirror(self.local(), None, vec![], self.serving.replication_slot());
        for change in self.plan.reconcile(now_ms(), &[], &[]) {
            self.serving.select_replication(&change.session, &[]).await;
        }
        self.inventory(mirrors, None).await;
    }

    pub(super) async fn fund(&mut self, mirrors: &InventoryMirrors) {
        let main = self
            .reasons
            .values()
            .find_map(|(_, coverage)| match coverage {
                Coverage::Active { main, .. } => Some(main.clone()),
                _ => None,
            });
        self.inventory(mirrors, main).await;
        self.funding = self.funding(mirrors).await;
        self.budget = Some(
            self.serving
                .replication_budget(&self.scope(), self.funding.bytes)
                .await,
        );
    }

    pub(super) async fn pins_changed(&mut self, mirrors: &InventoryMirrors) {
        if self.inventory.is_none() {
            return;
        }
        let next = self.funding(mirrors).await;
        if next != self.funding {
            if next.bytes != self.funding.bytes {
                self.budget = Some(
                    self.serving
                        .replication_budget(&self.scope(), next.bytes)
                        .await,
                );
            }
            self.funding = next;
            self.permit(mirrors);
        }
    }

    pub(super) fn permit(&self, mirrors: &InventoryMirrors) {
        let pins = if self.blocked() {
            None
        } else {
            self.funding.pins.clone()
        };
        mirrors.permit_mirror(
            self.local(),
            pins,
            self.eligible.clone(),
            self.serving.replication_slot(),
        );
    }

    pub(super) async fn select(&mut self, hive: &Hive, mirrors: &InventoryMirrors) {
        let local = self.local();
        let reasons: Vec<_> = self
            .reasons
            .values()
            .filter_map(|(row, c)| c.reason(row))
            .collect();
        let selected = reasons
            .iter()
            .flat_map(|reason| reason.objects.iter().copied())
            .collect();
        let docs = documents(&selected);
        let mut sources = Vec::new();
        self.eligible.clear();
        for (&peer, session) in &self.incoming {
            let mut standing = Objects::new();
            for &doc in &docs {
                if hive
                    .standing(doc.into(), &[local, peer])
                    .await
                    .iter()
                    .all(Option::is_some)
                {
                    standing.insert(doc.to_bytes());
                }
            }
            if self
                .inventory
                .as_ref()
                .is_some_and(|id| standing.contains(&id.to_bytes32().unwrap()))
            {
                self.eligible.push(session.clone());
            }
            sources.push(Source {
                peer: peer.to_bytes(),
                session: session.clone(),
                incoming: true,
                standing,
            });
        }
        self.permit(mirrors);
        for change in self.plan.reconcile(now_ms(), &reasons, &sources) {
            tracing::debug!(
                docs = change.selected.len(),
                "hosted device pulls from a session"
            );
            // A replacement starts closed; the next pair snapshot acquires
            // afresh. A stale change cannot clear the replacement's selection.
            self.serving
                .select_replication(&change.session, &documents(&change.selected))
                .await;
        }
    }
}
