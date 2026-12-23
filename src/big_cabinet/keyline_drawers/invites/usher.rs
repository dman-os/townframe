//! Usher incoming-bid discovery, manager custody interest projection, and unbound target proxy
//! (`G''`) commitment verification (ADR 077 sections 6 and 7).

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use big_cabinet_core::DocId;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::invite::InviteBid;
use big_cabinet_core::invite::InviteRecord;
use big_cabinet_core::invite::KnownInviteRecordStatus;
use big_cabinet_core::invite::decode_b64url;
use big_cabinet_core::invite::drawer_invite_commitment;
use big_hive::Known;
use big_hive::PrekeyBundle;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;

use super::InviteHostError;
use super::doc_ops::read_all_datums;
use super::doc_ops::read_datum;
use super::doc_ops::read_hydrated;
use crate::keyline_drawers::found::descriptor_by_edge;
use crate::keyline_drawers::host::HostError;
use crate::keyline_drawers::host::KeylineDrawers;
use crate::keyline_drawers::members::DrawerError;

pub(super) fn decode_bundle(encoded: &str) -> Result<PrekeyBundle, InviteHostError> {
    let bytes =
        decode_b64url(encoded).map_err(|e| InviteHostError::Failed(format!("bundle b64: {e}")))?;
    PrekeyBundle::from_bytes(&bytes)
        .map_err(|e| InviteHostError::Failed(format!("bundle decode: {e}")))
}

/// What one per-invitee bid realm offers for review.
pub(super) enum DiscoveredBid {
    /// The invitee's bid: the one document rooted in the realm. Boxed because `InviteBid` is the
    /// large variant and the realm list is a cold review path, not a per-message cost.
    Bid { doc: DocId, bid: Box<InviteBid> },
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

    /// Every participant follows the member list. Only managers also follow
    /// private invite metadata, active invite drawers and incoming usher bids.
    pub(in crate::keyline_drawers) async fn metadata_interests(
        &self,
    ) -> Result<Vec<(IndividualId, DocId)>, HostError> {
        let mut wanted = Vec::new();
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
            match open.require_manager().await {
                Ok(_) => {}
                Err(DrawerError::Denied { .. }) => continue,
                Err(err) => return Err(err.into()),
            }
            let manager_meta = open.manager_meta_doc();
            wanted.push((open.acting().device, manager_meta.clone()));

            let Some(records) = read_hydrated(self.hive(), manager_meta, |doc| {
                read_all_datums::<InviteRecord>(doc)
            })
            .await?
            else {
                continue;
            };
            for (_, record) in records {
                if record.status.known() != Some(KnownInviteRecordStatus::Open) {
                    continue;
                }
                let (usher, _, owner_device) = self.import_record_custody(&record, true).await?;
                wanted.push((owner_device, record.invite_descriptor.clone()));
                wanted.push((owner_device, record.invite_doc.clone()));
                for doc in self.usher_bid_docs(usher).await {
                    wanted.push((usher, doc));
                }
            }
        }
        Ok(wanted)
    }

    /// Content is rooted in the bid drawer. A curator's separate attestation is not another bid.
    async fn rooted_bid_docs(&self, drawer: Identifier) -> Vec<DocId> {
        let roots: BTreeSet<_> = self
            .hive()
            .supplies_into(drawer)
            .await
            .into_iter()
            .filter(|grant| grant.conveys.is_some() && grant.issuer == grant.subject)
            .map(|grant| grant.subject)
            .collect();
        let mut docs = Vec::new();
        for root in roots {
            if self.hive().known_as(root).await == Some(Known::Document) {
                docs.push(DocId::new(root.to_bytes()));
            }
        }
        docs
    }

    /// Every descriptor and content document in per-invitee bid realms granted to `usher`.
    async fn usher_bid_docs(&self, usher: IndividualId) -> Vec<DocId> {
        let mut docs = Vec::new();
        let mut seen_drawers = BTreeSet::new();
        for role_grant in self.hive().supplies_into(Identifier::from(usher)).await {
            if role_grant.conveys.is_none() {
                continue;
            }
            for drawer_grant in self.hive().supplies_into(role_grant.subject).await {
                if drawer_grant.conveys.is_none() {
                    continue;
                }
                let candidate = DrawerId::new(GroupKey(drawer_grant.subject.to_bytes()));
                if !seen_drawers.insert(candidate) {
                    continue;
                }
                let Some(descriptor) = descriptor_by_edge(self.hive(), candidate).await else {
                    continue;
                };
                docs.push(descriptor);
                docs.extend(self.rooted_bid_docs(drawer_grant.subject).await);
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
                let mut rooted = self.rooted_bid_docs(drawer_grant.subject).await;
                if rooted.len() > 1 {
                    tracing::warn!(
                        ?bid_drawer,
                        documents = rooted.len(),
                        "bid realm roots more than one document; refusing to guess the bid"
                    );
                    bids.push((reference, DiscoveredBid::Ambiguous));
                    continue;
                }
                let Some(doc_id) = rooted.pop() else {
                    continue;
                };
                if let Some(Some(bid)) = read_hydrated(self.hive(), &doc_id, |doc| {
                    read_datum::<InviteBid>(doc, "main")
                })
                .await?
                {
                    bids.push((
                        reference,
                        DiscoveredBid::Bid {
                            doc: doc_id,
                            bid: Box::new(bid),
                        },
                    ));
                }
            }
        }
        // One entry per realm, and realms are distinct drawers, so this is a total order.
        bids.sort_by_key(|a| a.0.drawer);
        Ok(bids)
    }

    /// Inspect every unbound target proxy (`G''`) for incoming drawer admissions, verifying
    /// `BLAKE3("drawer-invite" || drawer_id || nonce) == invite_commitment` before binding `G''`
    /// into `big_cabinet_realms` or discarding it on mismatch / duplicate admission.
    pub(in crate::keyline_drawers) async fn follow_unbound(&self) -> Result<(), HostError> {
        for unbound in self.realms().unbound_realms().await? {
            let group_id =
                Identifier::from_bytes(unbound.group.0).expect("an unbound group is a key");
            let mut frontier = vec![group_id];
            let mut visited = BTreeSet::from([group_id]);
            let mut candidates = BTreeMap::<DrawerId, DocId>::new();

            for _hop in 0..3 {
                let mut next = Vec::new();
                for node in frontier {
                    for grant in self.hive().supplies_into(node).await {
                        if grant.conveys.is_none() || !visited.insert(grant.subject) {
                            continue;
                        }
                        let maybe_drawer = DrawerId::new(GroupKey(grant.subject.to_bytes()));
                        if let Some(descriptor) =
                            descriptor_by_edge(self.hive(), maybe_drawer).await
                            && self
                                .hive()
                                .agent_access_on(group_id, grant.subject)
                                .await
                                .is_some()
                        {
                            candidates.insert(maybe_drawer, descriptor);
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

            if candidates.is_empty() {
                continue;
            }
            if candidates.len() > 1 {
                tracing::warn!(
                    group = %unbound.group,
                    count = candidates.len(),
                    "discarding unbound invite proxy admitted to multiple drawers"
                );
                self.unserve_individual(unbound.device).await;
                self.realms().discard_unbound(unbound.group).await?;
                continue;
            }
            let (drawer_id, descriptor_doc) = candidates.into_iter().next().unwrap();
            let actual = drawer_invite_commitment(drawer_id, &unbound.nonce);
            if actual != unbound.invite_commitment {
                tracing::warn!(
                    ?drawer_id,
                    group = %unbound.group,
                    "discarding unbound invite proxy on invite_commitment mismatch"
                );
                self.unserve_individual(unbound.device).await;
                self.realms().discard_unbound(unbound.group).await?;
                continue;
            }
            match self
                .realms()
                .bind_unbound(unbound.group, drawer_id, &descriptor_doc)
                .await
            {
                Ok(realm) => {
                    self.minted(&realm).await;
                    let entry = self.entry(drawer_id).await?;
                    self.await_admission(&entry).await;
                    self.judge(&entry).await?;
                }
                Err(crate::keyline_drawers::realm::RealmError::Held) => {
                    tracing::warn!(
                        ?drawer_id,
                        group = %unbound.group,
                        "discarding unbound invite proxy for drawer already held locally"
                    );
                    self.unserve_individual(unbound.device).await;
                    self.realms().discard_unbound(unbound.group).await?;
                }
                Err(err) => return Err(err.into()),
            }
        }
        Ok(())
    }
}
