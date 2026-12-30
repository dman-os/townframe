//! Usher incoming-bid discovery, manager custody interest projection, and unbound target proxy
//! (`G''`) commitment verification (ADR 077 sections 6 and 7).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use automerge::Automerge;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::anchoring::Identity;
use big_cabinet_core::anchoring::NodeTicket;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::doc_ticket::DocTicket;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::invite::InviteAdmission;
use big_cabinet_core::invite::InviteBid;
use big_cabinet_core::invite::InviteKind;
use big_cabinet_core::invite::InviteRecord;
use big_cabinet_core::invite::KnownInviteAdmissionStatus;
use big_cabinet_core::invite::KnownInviteRecordStatus;
use big_cabinet_core::invite::decode_b64url;
use big_cabinet_core::invite::drawer_invite_commitment;
use big_cabinet_core::profile::Profile;
use big_hive::Known;
use big_hive::PrekeyBundle;
use jiff::Timestamp;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::InviteHostError;
use super::doc_ops::read_all_datums;
use super::doc_ops::read_datum;
use super::doc_ops::read_each_datum;
use super::doc_ops::read_hydrated;
use super::document::contact;
use super::document::resolve;
use crate::doc::gate::Gate;
use crate::doc::gate::Verdict;
use crate::keyline_drawers::doc_ticket::MAX_VIA;
use crate::keyline_drawers::follow::InviteWatches;
use crate::keyline_drawers::follow::UnboundWatch;
use crate::keyline_drawers::follow::UsherWatch;
use crate::keyline_drawers::found::descriptor_by_edge;
use crate::keyline_drawers::host::HostError;
use crate::keyline_drawers::host::KeylineDrawers;
use crate::keyline_drawers::members::DrawerError;
use crate::keyline_drawers::realm::BidOutcome;

// Per open link: one descriptor/bid pair per pending attempt. Only an approved,
// graph-bound delivery may keep its one pinned document outside this budget.
const MAX_WATCHED_BIDS: usize = 32;

pub(super) fn decode_bundle(encoded: &str) -> Result<PrekeyBundle, InviteHostError> {
    let bytes =
        decode_b64url(encoded).map_err(|e| InviteHostError::Failed(format!("bundle b64: {e}")))?;
    PrekeyBundle::from_bytes(&bytes)
        .map_err(|e| InviteHostError::Failed(format!("bundle decode: {e}")))
}

/// Resolve all references against the same snapshot as the bid. A missing optional
/// reference is fine; a present but unresolvable reference invalidates the offer.
pub(super) struct ResolvedBid {
    pub offered_group: GroupKey,
    pub device_card: String,
    pub proof: Vec<String>,
    pub profile: OfferedProfile,
    pub identity: Option<Identity>,
    pub expires_at: Option<Timestamp>,
}

/// The profile a bid comes with.
pub(super) enum OfferedProfile {
    /// The bidder's own word, copied into the bid.
    Stated(Profile),
    /// A document elsewhere, by the ticket at a slot of the bid, and the nodes the ticket names.
    Ticket {
        slot: String,
        ticket: DocTicket,
        nodes: Vec<NodeTicket>,
    },
}

impl ResolvedBid {
    pub(super) fn expired(&self) -> bool {
        self.expires_at
            .is_some_and(|expiry| Timestamp::now() >= expiry)
    }

    fn read(doc: &Automerge, invite_expiry: Option<Timestamp>) -> Result<Option<Self>, String> {
        let Some(bid) = read_datum::<InviteBid>(doc, "main")? else {
            return Ok(None);
        };
        if bid.kind != InviteKind::DrawerInvite {
            return Err("unsupported bid kind".into());
        }
        let node = resolve::<NodeTicket>(doc, &bid.node)?;
        // Validate the peer's contact before offering it for review. Only the card,
        // not its temporary delivery routes, belongs in a decision.
        contact(&node)?;
        let profile = match bid.profile {
            Some(reference) if reference.key().tag().as_str() == DocTicket::ID => {
                let ticket = resolve::<DocTicket>(doc, &reference)?;
                if ticket.via.len() > MAX_VIA {
                    return Err("oversized ticket".into());
                }
                let nodes = ticket
                    .via
                    .iter()
                    .map(|node| resolve::<NodeTicket>(doc, node))
                    .collect::<Result<_, _>>()?;
                OfferedProfile::Ticket {
                    slot: String::from_utf8_lossy(reference.key().slot_bytes()).into_owned(),
                    ticket,
                    nodes,
                }
            }
            Some(reference) => OfferedProfile::Stated(resolve::<Profile>(doc, &reference)?),
            // Every admitted proxy gets an editable profile, even an anonymous bidder.
            None => OfferedProfile::Stated(Profile {
                display_name: None,
                attestation: None,
                extra: Default::default(),
            }),
        };
        let identity = bid
            .identity
            .as_ref()
            .map(|r| resolve::<Identity>(doc, r))
            .transpose()?;
        Ok(Some(Self {
            offered_group: bid.offered_group,
            device_card: node.contact_card,
            proof: bid.proof,
            profile,
            identity,
            // A bidder can shorten its term but cannot extend the manager's deadline.
            expires_at: invite_expiry.into_iter().chain(bid.expires_at).min(),
        }))
    }
}

/// What one per-invitee bid realm offers for review.
pub(super) enum DiscoveredBid {
    /// The invitee's bid: the one document rooted in the realm.
    Bid { doc: DocId, bid: Box<ResolvedBid> },
    /// The realm roots more than one document, so which one is the bid cannot be known. No
    /// admission can be reviewed from it; [`discover_usher_bids`](KeylineDrawers::discover_usher_bids)
    /// records it so `admitBid` and `rejectBid` fail instead of picking one.
    Ambiguous,
}

impl KeylineDrawers {
    /// Import and serve the usher and throwaway invite owner device for an open `InviteRecord`,
    /// returning `(usher_id, owner_steward_id, owner_device_id)`.
    pub(super) async fn import_record_custody(
        &self,
        record: &InviteRecord,
        serve: bool,
    ) -> Result<(IndividualId, IndividualId, IndividualId), HostError> {
        let usher_bundle = decode_bundle(&record.usher_bundle)?;
        let owner_steward_bundle = decode_bundle(&record.owner_steward_bundle)?;
        let owner_device_bundle = decode_bundle(&record.owner_device_bundle)?;

        let usher = self
            .realms()
            .import_invite_individual(self.hive(), &usher_bundle, true, serve)
            .await?;
        let owner_steward = self
            .realms()
            .import_invite_individual(self.hive(), &owner_steward_bundle, true, false)
            .await?;
        let owner_device = self
            .realms()
            .import_invite_individual(self.hive(), &owner_device_bundle, true, serve)
            .await?;
        self.register_steward(owner_steward);
        if serve {
            self.serve_individual(usher).await;
            self.serve_individual(owner_device).await;
        }
        Ok((usher, owner_steward, owner_device))
    }

    /// Every participant follows the member list, and everyone but a relay the
    /// sensitive metadata doc. Only managers also follow private invite metadata,
    /// active invite drawers and incoming usher bids.
    pub(in crate::keyline_drawers) async fn metadata_interests(
        &self,
        watches: &mut InviteWatches,
    ) -> Result<Vec<(IndividualId, DocId)>, HostError> {
        self.project_metadata(watches, MAX_WATCHED_BIDS).await
    }

    async fn project_metadata(
        &self,
        watches: &mut InviteWatches,
        pending_limit: usize,
    ) -> Result<Vec<(IndividualId, DocId)>, HostError> {
        let mut previous = std::mem::take(&mut watches.ushers);
        // Skip signature checks on unrelated wakes. A graph invalidation clears
        // `visited`; ManagerMeta heads catch both directions of a decision change.
        let cached = Arc::new(
            previous
                .iter()
                .filter(|(_, watch)| !watch.visited.is_empty())
                .map(|(id, watch)| (*id, watch.manager_heads.clone()))
                .collect::<BTreeMap<_, _>>(),
        );
        let mut wanted: Vec<_> = watches
            .unbound
            .values()
            .filter_map(|watch| watch.candidate.as_ref())
            .map(|(device, reference)| (*device, reference.descriptor.clone()))
            .collect();
        for reference in self.held_drawers().await? {
            let open = match self.get(reference).await {
                Ok(open) => open,
                // The realm or descriptor can disappear or lose standing after held_drawers.
                Err(
                    HostError::NoRealm(_)
                    | HostError::Drawer(DrawerError::Absent | DrawerError::Unreadable),
                ) => continue,
                Err(err) => return Err(err),
            };
            wanted.push((open.acting().device, open.descriptor().member_list.clone()));
            // Source bytes are not a prerequisite for fetching them. Bind the directory to
            // the current grants first. Partial replication or an invalid directory drops
            // this lease, not unrelated metadata watches; the next move re-evaluates it.
            match open.verified_roster_source().await {
                Ok(Some(source)) => {
                    if open.readable_by_realm(source).await {
                        wanted.push((open.acting().device, crate::hive::doc_id(source)));
                    }
                }
                Ok(None) | Err(DrawerError::Absent | DrawerError::NotADescriptor) => {}
                Err(err) => return Err(err.into()),
            }
            // A relay opens the same descriptor, which names this doc, but holds nothing over it:
            // an interest of its device could never be served.
            if let Some(sensitive) = open.sensitive_meta_doc() {
                let document =
                    crate::hive::document_id(sensitive).map_err(|_| DrawerError::NotADescriptor)?;
                if open.readable_by_realm(document).await {
                    wanted.push((open.acting().device, sensitive.clone()));
                }
            }
            match open.require_manager().await {
                Ok(_) => {}
                Err(DrawerError::Denied { .. }) => continue,
                Err(err) => return Err(err.into()),
            }
            let manager_meta = open.manager_meta_doc();
            wanted.push((open.acting().device, manager_meta.clone()));

            let prior = Arc::clone(&cached);
            let snapshot = move |doc: &Automerge| {
                let records = read_all_datums::<InviteRecord>(doc)?;
                let heads = doc.get_heads();
                let mut changed = BTreeMap::new();
                for (_, record) in &records {
                    if record.status.known() == Some(KnownInviteRecordStatus::Open)
                        && prior.get(&record.invite_drawer) != Some(&heads)
                    {
                        // An empty map also matters: the last decision was withdrawn.
                        changed.insert(record.invite_drawer, BTreeMap::new());
                    }
                }
                if changed.is_empty() {
                    return Ok((records, heads, changed));
                }
                // Only manager-signed decisions at their own link/attempt slot
                // can retire an attempt or justify an uncapped delivery lease.
                let gate = Gate::new(doc, &heads);
                for (slot, decision) in read_each_datum::<InviteAdmission>(doc)? {
                    let Ok(decision) = decision else { continue };
                    let Some(decisions) = changed.get_mut(&decision.invite_drawer) else {
                        continue;
                    };
                    let invite = DrawerId::new(decision.invite_drawer);
                    let realm = DrawerId::new(decision.invite_realm);
                    if slot != format!("{invite}:{realm}")
                        || !matches!(
                            decision.status.known(),
                            Some(
                                KnownInviteAdmissionStatus::Admitted
                                    | KnownInviteAdmissionStatus::Rejected
                            )
                        )
                    {
                        continue;
                    }
                    let key = DatumKey::from_text(InviteAdmission::ID, &slot)
                        .expect("a pair of drawer IDs is a valid admission slot");
                    if let Ok(id) = Identifier::from_bytes(decision.invite_realm.0)
                        && matches!(
                            gate.verify(&key),
                            Verdict::Accepted {
                                native: Some(_),
                                ..
                            }
                        )
                    {
                        decisions.insert(id, decision);
                    }
                }
                Ok((records, heads, changed))
            };
            let Some((records, heads, mut changed)) =
                read_hydrated(self.hive(), manager_meta, snapshot).await?
            else {
                continue;
            };
            for (_, record) in records {
                if record.status.known() != Some(KnownInviteRecordStatus::Open)
                    || record.expires_at.is_some_and(|end| Timestamp::now() >= end)
                {
                    continue;
                }
                let id = record.invite_drawer;
                let mut watch = match previous.remove(&id) {
                    Some(watch) if watch.record == record => watch,
                    _ => {
                        let (usher, _, owner) = self.import_record_custody(&record, true).await?;
                        UsherWatch {
                            manager_heads: Vec::new(),
                            record,
                            usher,
                            owner,
                            visited: BTreeSet::new(),
                            docs: Vec::new(),
                        }
                    }
                };
                if let Some(decisions) = changed.remove(&id) {
                    watch.visited.clear();
                    watch.docs = self
                        .usher_bid_docs(
                            watch.usher,
                            open.acting().drawer,
                            &mut watch.visited,
                            &decisions,
                            pending_limit,
                        )
                        .await;
                    watch.manager_heads.clone_from(&heads);
                }
                wanted.push((watch.owner, watch.record.invite_descriptor.clone()));
                wanted.push((watch.owner, watch.record.invite_doc.clone()));
                wanted.extend(watch.docs.iter().cloned().map(|doc| (watch.usher, doc)));
                watches.ushers.insert(id, watch);
            }
        }
        Ok(wanted)
    }

    /// Content is rooted in the bid drawer. A curator's separate attestation is not another bid.
    /// Two distinct document roots prove ambiguity; neither review nor leasing needs a third.
    async fn rooted_bid_docs(
        &self,
        drawer: Identifier,
        mut visited: Option<&mut BTreeSet<Identifier>>,
    ) -> Vec<DocId> {
        let mut seen = BTreeSet::new();
        let mut docs = Vec::new();
        for grant in self.hive().supplies_into(drawer).await {
            let root = grant.subject;
            if grant.conveys.is_none() || grant.issuer != root || !seen.insert(root) {
                continue;
            }
            // An establishment can arrive after the delegation. Remember even
            // an unclassified subject so the access feed can invalidate the walk.
            if let Some(visited) = visited.as_deref_mut() {
                visited.insert(root);
            }
            if self.hive().known_as(root).await == Some(Known::Document) {
                docs.push(DocId::new(root.to_bytes()));
                if docs.len() == 2 {
                    break;
                }
            }
        }
        docs
    }

    // Follow the same reverse Relay edge as descriptor_by_edge. Remember its
    // audience even before the document's establishment has reached this hive.
    async fn watched_descriptor(
        &self,
        drawer: Identifier,
        visited: &mut BTreeSet<Identifier>,
    ) -> Option<DocId> {
        let direct = self
            .hive()
            .members_of(&[drawer], big_hive::Reach::Direct)
            .await;
        for (&member, &power) in direct.get(&drawer)? {
            if power == keyline::power::Power::Relay {
                visited.insert(member);
                if self.hive().known_as(member).await == Some(Known::Document) {
                    return Some(DocId::new(member.to_bytes()));
                }
            }
        }
        None
    }

    /// Validate only the approved addresses, independently of how far the
    /// pending walk gets. The manager pins a particular bid, never a right to
    /// choose another document later. The delivery dialer checks its contents
    /// (offered proxy and device card) before dialing, once the bytes arrive.
    async fn delivery_docs(
        &self,
        target: DrawerId,
        roles: &BTreeSet<Identifier>,
        decisions: &BTreeMap<Identifier, InviteAdmission>,
        visited: &mut BTreeSet<Identifier>,
    ) -> Vec<DocId> {
        let target = Identifier::from_bytes(target.node().0).expect("an open drawer is a key");
        // Point the graph reads at the decisions, not at every unreviewed
        // applicant. Batch the checks so each kind sees one Keyline snapshot.
        let mut approved = Vec::new();
        let mut groups = Vec::new();
        let mut subjects = Vec::new();
        for (&realm, decision) in decisions {
            if decision.status.known() != Some(KnownInviteAdmissionStatus::Admitted) {
                continue;
            }
            let (Ok(group), Ok(descriptor), Ok(bid)) = (
                Identifier::from_bytes(decision.offered_group.0),
                crate::hive::document_id(&decision.invite_realm_descriptor),
                crate::hive::document_id(&decision.bid_doc),
            ) else {
                continue;
            };
            let descriptor = Identifier::from(descriptor);
            let bid = Identifier::from(bid);
            visited.extend([target, group, realm, descriptor, bid]);
            groups.push(group);
            subjects.extend([realm, bid]);
            approved.push((realm, descriptor, bid, &decision.bid_doc));
        }
        if approved.is_empty() {
            return Vec::new();
        }
        let standing = self.hive().standing(target, &groups).await;
        let about = self.hive().delegations_about(&subjects).await;
        let mut docs = Vec::new();
        for ((realm, descriptor, bid, doc), access) in approved.into_iter().zip(standing) {
            // As in demands::delivery, a relay may receive its committed grant.
            // The usher, by contrast, needs Read through this bid realm's role.
            let links = &about[&realm];
            if access.is_none()
                || !links
                    .iter()
                    .any(|edge| edge.audience == descriptor && edge.conveys == Some(Power::Relay))
                || !links
                    .iter()
                    .any(|edge| roles.contains(&edge.audience) && edge.conveys >= Some(Power::Read))
            {
                continue;
            }
            // A readable document, or even a curator's attestation, is not
            // enough. Its own founding must root it in the recorded realm.
            if about[&bid].iter().any(|grant| {
                grant.issuer == bid && grant.audience == realm && grant.conveys >= Some(Power::Read)
            }) && self.hive().known_as(descriptor).await == Some(Known::Document)
                && self.hive().known_as(bid).await == Some(Known::Document)
            {
                docs.push(doc.clone());
            }
        }
        docs
    }

    /// Project whole descriptor/bid pairs, never a prefix of a realm's roots.
    /// An attempt is its realm, not the bidder's optional profile or identity.
    async fn usher_bid_docs(
        &self,
        usher: IndividualId,
        target: DrawerId,
        visited: &mut BTreeSet<Identifier>,
        decisions: &BTreeMap<Identifier, InviteAdmission>,
        limit: usize,
    ) -> Vec<DocId> {
        let mut seen_drawers = BTreeSet::new();
        visited.insert(Identifier::from(usher));
        // Keyline does not promise a row order. Traverse distinct live roles
        // and drawers in key order so a refresh keeps the same bounded set.
        let mut roles = BTreeSet::new();
        for grant in self.hive().supplies_into(Identifier::from(usher)).await {
            visited.insert(grant.subject);
            if grant.conveys >= Some(Power::Read) {
                roles.insert(grant.subject);
            }
        }
        let mut docs = self.delivery_docs(target, &roles, decisions, visited).await;
        let mut remaining = limit;
        if remaining == 0 {
            return docs;
        }
        for role in roles {
            let mut grants = self.hive().supplies_into(role).await;
            grants.sort_unstable_by_key(|grant| grant.subject);
            for grant in grants {
                let drawer = grant.subject;
                if decisions.contains_key(&drawer) {
                    continue;
                }
                visited.insert(drawer);
                if grant.conveys < Some(Power::Read) || !seen_drawers.insert(drawer) {
                    continue;
                }
                let Some(descriptor) = self.watched_descriptor(drawer, visited).await else {
                    continue;
                };
                let roots = self.rooted_bid_docs(drawer, Some(visited)).await;
                if roots.len() != 1 {
                    continue;
                }
                docs.push(descriptor);
                docs.extend(roots);
                remaining -= 1;
                if remaining == 0 {
                    return docs;
                }
            }
        }
        docs
    }

    /// Hydrate every `InviteBid` document currently readable by `usher`.
    ///
    /// A bid realm that roots more than one document is reported as [`DiscoveredBid::Ambiguous`]
    /// rather than as one of them: the invitee roots exactly one document in the realm it founds
    /// for the bid, so choosing among several would admit a guess.
    pub(super) async fn discover_usher_bids(
        &self,
        usher: IndividualId,
        invite_expiry: Option<Timestamp>,
    ) -> Result<Vec<(DrawerRef, DiscoveredBid)>, HostError> {
        let mut bids = Vec::new();
        let mut seen_drawers = BTreeSet::new();
        for role_grant in self.hive().supplies_into(Identifier::from(usher)).await {
            if role_grant.conveys.is_none() {
                continue;
            }
            for drawer_grant in self.hive().supplies_into(role_grant.subject).await {
                if drawer_grant.conveys.is_none() {
                    continue;
                }
                let bid_drawer = DrawerId::new(GroupKey(drawer_grant.subject.to_bytes()));
                if !seen_drawers.insert(bid_drawer) {
                    continue;
                }
                let Some(descriptor) = descriptor_by_edge(self.hive(), bid_drawer).await else {
                    continue;
                };
                let reference = DrawerRef {
                    drawer: bid_drawer,
                    descriptor,
                };
                let mut rooted = self.rooted_bid_docs(drawer_grant.subject, None).await;
                if rooted.len() > 1 {
                    tracing::warn!(
                        ?bid_drawer,
                        "bid realm roots more than one document; refusing to guess the bid"
                    );
                    bids.push((reference, DiscoveredBid::Ambiguous));
                    continue;
                }
                let Some(doc_id) = rooted.pop() else {
                    continue;
                };
                // Keep peer schema/reference errors local to this realm; hive read
                // failures still propagate rather than silently losing other bids.
                match read_hydrated(self.hive(), &doc_id, move |doc| {
                    Ok(ResolvedBid::read(doc, invite_expiry))
                })
                .await?
                {
                    Some(Ok(Some(bid))) => bids.push((
                        reference,
                        DiscoveredBid::Bid {
                            doc: doc_id,
                            bid: Box::new(bid),
                        },
                    )),
                    Some(Err(_)) => tracing::warn!(?bid_drawer, "ignoring malformed invite bid"),
                    Some(Ok(None)) | None => {}
                }
            }
        }
        // One entry per realm, and realms are distinct drawers, so this is a total order.
        bids.sort_by_key(|a| a.0.drawer);
        Ok(bids)
    }

    async fn admission_candidates(
        &self,
        group_id: Identifier,
        dependencies: &mut BTreeSet<Identifier>,
    ) -> BTreeMap<DrawerId, DocId> {
        let mut frontier = vec![group_id];
        let mut visited = BTreeSet::from([group_id]);
        let mut candidates = BTreeMap::new();
        for _hop in 0..3 {
            let mut next = Vec::new();
            for node in frontier {
                for grant in self.hive().supplies_into(node).await {
                    dependencies.insert(grant.subject);
                    if grant.conveys.is_none() || !visited.insert(grant.subject) {
                        continue;
                    }
                    // A probed descriptor is a dependency, not a step in the graph walk.
                    if let Some(descriptor) =
                        self.watched_descriptor(grant.subject, dependencies).await
                        && self
                            .hive()
                            .agent_access_on(group_id, grant.subject)
                            .await
                            .is_some()
                    {
                        let drawer = DrawerId::new(GroupKey(grant.subject.to_bytes()));
                        candidates.insert(drawer, descriptor);
                    } else {
                        next.push(grant.subject);
                    }
                }
            }
            if next.is_empty() {
                break;
            }
            frontier = next;
        }
        candidates
    }

    /// Inspect every unbound target proxy (`G''`) for incoming drawer admissions, verifying
    /// `BLAKE3("drawer-invite" || drawer_id || nonce) == invite_commitment` before binding `G''`
    /// into `big_cabinet_realms` or discarding it on mismatch / duplicate admission.
    pub(in crate::keyline_drawers) async fn follow_unbound(
        &self,
        watches: &mut InviteWatches,
    ) -> Result<(), HostError> {
        let _binding = self
            .binding
            .acquire()
            .await
            .expect("the binding permit is never closed");
        let mut previous = std::mem::take(&mut watches.unbound);
        watches.unbound_expiry = None;
        for unbound in self.realms().unbound_realms().await? {
            let expired = || {
                unbound
                    .expires_at
                    .is_some_and(|end| Timestamp::now() >= end)
            };
            if expired() {
                continue;
            }
            let group_id =
                Identifier::from_bytes(unbound.group.0).expect("an unbound group is a key");
            let watch = if let Some(watch) = previous.remove(&unbound.group) {
                watch
            } else {
                let mut visited = BTreeSet::from([group_id]);
                let candidates = self.admission_candidates(group_id, &mut visited).await;
                if candidates.len() > 1 {
                    tracing::warn!(
                        group = %unbound.group,
                        count = candidates.len(),
                        "discarding unbound invite proxy admitted to multiple drawers"
                    );
                    self.unserve_individual(unbound.device).await;
                    self.realms()
                        .discard_unbound(unbound.group, BidOutcome::Invalid)
                        .await?;
                    continue;
                }
                let candidate = candidates
                    .into_iter()
                    .next()
                    .map(|(drawer, descriptor)| (unbound.device, DrawerRef { drawer, descriptor }));
                UnboundWatch { visited, candidate }
            };
            let Some((device, reference)) = &watch.candidate else {
                watches.track_unbound(unbound.group, unbound.expires_at, watch);
                continue;
            };
            let drawer_id = reference.drawer;
            let actual = drawer_invite_commitment(drawer_id, &unbound.nonce);
            if actual != unbound.invite_commitment {
                tracing::warn!(
                    ?drawer_id,
                    group = %unbound.group,
                    "discarding unbound invite proxy on invite_commitment mismatch"
                );
                self.unserve_individual(unbound.device).await;
                self.realms()
                    .discard_unbound(unbound.group, BidOutcome::Invalid)
                    .await?;
                continue;
            }
            // Binding atomically removes the durable collection route. A reverse
            // edge identifies a document, but only a readable descriptor that
            // names this drawer lets ordinary following take over after restart.
            let acting = super::Realm {
                drawer: drawer_id,
                group: unbound.group,
                steward: unbound.steward,
                device: *device,
            };
            match super::OpenDrawer::open(self.hive(), acting, reference.clone()).await {
                Ok(_) => {}
                Err(DrawerError::Absent | DrawerError::Unreadable) => {
                    watches.track_unbound(unbound.group, unbound.expires_at, watch);
                    continue;
                }
                Err(err) => return Err(err.into()),
            }
            // The cached path is not authority. A cut may have arrived during hydration.
            let target = Identifier::from_bytes(drawer_id.node().0).expect("a drawer is a key");
            if self
                .hive()
                .agent_access_on(group_id, target)
                .await
                .is_none()
                || expired()
            {
                continue;
            }
            match self
                .realms()
                .bind_unbound(unbound.group, drawer_id, &reference.descriptor)
                .await
            {
                Ok(realm) => {
                    self.minted(&realm).await;
                    let entry = self.entry(drawer_id).await?;
                    self.await_admission(&entry).await;
                    self.judge(&entry).await?;
                }
                Err(crate::keyline_drawers::realm::RealmError::Expired) => continue,
                Err(crate::keyline_drawers::realm::RealmError::Held) => {
                    tracing::warn!(
                        ?drawer_id,
                        group = %unbound.group,
                        "discarding unbound invite proxy for drawer already held locally"
                    );
                    self.unserve_individual(unbound.device).await;
                    self.realms()
                        .discard_unbound(unbound.group, BidOutcome::AlreadyHeld(drawer_id))
                        .await?;
                }
                Err(err) => return Err(err.into()),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use big_hive::Principal;
    use keyline::power::Power;

    use super::*;
    use crate::hive::Founding;
    use crate::keyline_drawers::invites::doc_ops::stage_datum;
    use crate::keyline_drawers::invites::doc_ops::write_datum;
    use crate::keyline_drawers::invites::document::node;
    use crate::keyline_drawers::invites::document::reference;
    use crate::keyline_drawers::invites::tests::Mesh;
    use crate::keyline_drawers::invites::tests::Site;
    use crate::keyline_drawers::members::OpenDrawer;

    mod rejection;

    #[tokio::test(flavor = "multi_thread")]
    async fn a_full_usher_stops_probing_and_never_leases_an_ambiguous_pair() {
        let mesh = Mesh::start();
        let site = Site::boot(0, &mesh).await;
        let hive = &site.test.hive;
        let usher = PrekeyBundle::mint_single_prekey(&mut rand08::rngs::OsRng);
        let card = usher.contact_card();
        let attempt = async || {
            let realms = site.drawers.realms();
            let steward = realms.mint_invite_individual(hive, false).await.unwrap();
            let device = realms.mint_invite_individual(hive, true).await.unwrap();
            site.drawers
                .found_temporary(steward, device, &card)
                .await
                .unwrap()
        };
        // Only the graph is needed. No bid content or identity has been reviewed.
        let root = async |open: &OpenDrawer| {
            let drawer = Identifier::from_bytes(open.reference().drawer.node().0).unwrap();
            let reservation = hive.reserve_doc();
            Founding::new()
                .rooted(vec![(Principal::Id(drawer), Power::Edit)])
                .with_history(stage_datum("main", &node(&card.to_bytes(), &[])).unwrap())
                .reserved(&reservation)
                .found(hive, open.acting().device)
                .await
                .unwrap();
            crate::hive::doc_id(reservation.id())
        };
        let a = attempt().await;
        let wanted = async |visited: &mut BTreeSet<Identifier>| {
            site.drawers
                .usher_bid_docs(
                    usher.individual_id(),
                    a.reference().drawer,
                    visited,
                    &BTreeMap::new(),
                    1,
                )
                .await
        };
        assert!(wanted(&mut BTreeSet::new()).await.is_empty());
        let doc_a = root(&a).await;
        let b = attempt().await;
        let doc_b = root(&b).await;
        let mut visited = BTreeSet::new();
        let pair = wanted(&mut visited).await;
        let (selected, waiting, waiting_doc) = if pair.contains(&doc_a) {
            assert_eq!(pair, [a.reference().descriptor.clone(), doc_a]);
            (&a, &b, doc_b)
        } else {
            assert_eq!(pair, [b.reference().descriptor.clone(), doc_b]);
            (&b, &a, doc_a)
        };
        let deferred = Identifier::from(crate::hive::document_id(&waiting_doc).unwrap());
        assert!(!visited.contains(&deferred), "overflow roots were probed");
        root(selected).await;
        assert_eq!(
            wanted(&mut BTreeSet::new()).await,
            [waiting.reference().descriptor.clone(), waiting_doc]
        );
        waiting.remove_member(card.id().into()).await.unwrap();
        assert!(wanted(&mut BTreeSet::new()).await.is_empty());
        drop((a, b));
        site.shutdown().await;
        mesh.shutdown().await;
    }

    #[test]
    fn bid_requires_its_named_datums_and_uses_the_earlier_deadline() {
        let early = Timestamp::from_second(1).unwrap();
        let late = Timestamp::from_second(2).unwrap();
        let mut bid = InviteBid {
            kind: InviteKind::DrawerInvite,
            offered_group: GroupKey([1; 32]),
            proof: Vec::new(),
            node: reference::<NodeTicket>("selected"),
            profile: None,
            identity: None,
            expires_at: Some(early),
            extra: Default::default(),
        };
        let bundle = PrekeyBundle::mint_single_prekey(&mut rand08::rngs::OsRng);
        let node = node(&bundle.contact_card().to_bytes(), &[]);
        let mut doc = Automerge::new();
        let mut tx = doc.transaction();
        write_datum(&mut tx, "main", &bid).unwrap();
        write_datum(&mut tx, "main", &node).unwrap();
        tx.commit();
        // Do not substitute a node at the conventional slot for a dangling reference.
        assert!(ResolvedBid::read(&doc, None).is_err());
        let mut invalid = node.clone();
        invalid.contact_card = "!".into();
        let mut tx = doc.transaction();
        write_datum(&mut tx, "selected", &invalid).unwrap();
        tx.commit();
        assert!(ResolvedBid::read(&doc, None).is_err());
        let mut tx = doc.transaction();
        write_datum(&mut tx, "selected", &node).unwrap();
        tx.commit();
        let anonymous = ResolvedBid::read(&doc, Some(late)).unwrap().unwrap();
        assert_eq!(anonymous.device_card, node.contact_card);
        assert!(
            matches!(&anonymous.profile, OfferedProfile::Stated(profile) if profile.display_name.is_none())
        );
        assert_eq!(anonymous.identity, None);
        assert_eq!(anonymous.expires_at, Some(early));
        assert!(anonymous.expired());

        bid.profile = Some(reference::<Profile>("selected"));
        bid.identity = Some(reference::<Identity>("selected"));
        bid.expires_at = Some(late);
        let profile: Profile = serde_json::from_value(serde_json::json!({
            "displayName": "Alice", "future": true
        }))
        .unwrap();
        let identity: Identity = serde_json::from_value(serde_json::json!({
            "method": {"$type": "org.example.daybook.identity.did", "did": "did:plc:alice", "proof": "sig"},
            "alsoKnownAs": ["at://alice.example"]
        })).unwrap();
        let mut tx = doc.transaction();
        write_datum(&mut tx, "main", &bid).unwrap();
        write_datum(&mut tx, "selected", &profile).unwrap();
        tx.commit();
        assert!(ResolvedBid::read(&doc, None).is_err());
        let mut tx = doc.transaction();
        write_datum(&mut tx, "selected", &identity).unwrap();
        tx.commit();
        let resolved = ResolvedBid::read(&doc, Some(early)).unwrap().unwrap();
        assert!(matches!(resolved.profile, OfferedProfile::Stated(stated) if stated == profile));
        assert_eq!(resolved.identity, Some(identity));
        assert_eq!(resolved.expires_at, Some(early));
    }
}
