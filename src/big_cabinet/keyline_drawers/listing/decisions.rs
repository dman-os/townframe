//! A Relay to Delisted is an occurrence, not a grant to the document over the moderation
//! namespace. A reversal names one occurrence. A concurrent delisting not observed by Add
//! survives. Native authority coverage isn't the moderation rule: check both signers in
//! Curators, even when the original edge conveys nothing or the reversal is authority-inert.

use big_hive::MembershipBatch;
use big_hive::certificates::AfterMembership;
use big_hive::certificates::Annotation;
use keyhive_crypto::digest::Digest;
use keyline::contract::Version;
use keyline::delegation::Delegation;

use super::*;

#[derive(Clone, Copy)]
struct Roles {
    drawer: Identifier,
    shared: Option<Identifier>,
    delisted: Option<Identifier>,
    curators: Identifier,
}

struct Hide {
    edge: Delegated,
    reversed_by: BTreeSet<Identifier>,
}

/// Keep all qualifying signers, not only the representative stored on a listing row.
/// Removal needs to know whether *any* other signer supports the same decision.
struct Decisions {
    doc: Identifier,
    root: Option<Digest<Delegation>>,
    shared: Option<Power>,
    positives: Vec<Delegated>,
    hides: Vec<Hide>,
}

impl Roles {
    fn tracked(nodes: &BTreeMap<String, Identifier>) -> Option<Self> {
        Some(Self {
            drawer: *nodes.get(DRAWER)?,
            curators: *nodes.get(CURATORS)?,
            shared: nodes.get(SHARED).copied(),
            delisted: nodes.get(DELISTED).copied(),
        })
    }

    /// For a whole drawer, read the three audience indexes once. No per-document
    /// rediscovery of the nodes, the same grants, or a recurring signer's standing.
    async fn supplies(self, hive: &Hive) -> BTreeMap<Identifier, Vec<Delegated>> {
        let mut docs = BTreeMap::<Identifier, Vec<Delegated>>::new();
        for audience in [Some(self.drawer), self.shared, self.delisted]
            .into_iter()
            .flatten()
        {
            for edge in hive.supplies_into(audience).await {
                docs.entry(edge.subject).or_default().push(edge);
            }
        }
        docs
    }

    async fn observe(
        self,
        hive: &Hive,
        docs: BTreeMap<Identifier, Vec<Delegated>>,
    ) -> Vec<Decisions> {
        let mut keys = BTreeSet::new();
        let mut observed = Vec::with_capacity(docs.len());
        for (doc, about) in docs {
            // Check the actual root/supply, not aggregate authority (which may itself
            // derive from a moderation edge). Only a supply can qualify a Shared doc.
            let root = about
                .iter()
                .find(|edge| {
                    edge.issuer == doc
                        && edge.audience == self.drawer
                        && edge.conveys >= Some(Power::Edit)
                })
                .map(|edge| edge.id);
            let mut shared = None;
            let mut positives = Vec::new();
            let mut hides = Vec::new();
            let mut reversals = None;
            for edge in about {
                let supply = self.shared == Some(edge.audience)
                    && matches!(edge.power, Power::Read | Power::Edit)
                    && edge.conveys >= Some(Power::Read);
                if supply {
                    shared = shared.max(edge.conveys);
                }
                if edge.issuer == doc {
                    continue;
                }
                let signal = edge.power == Power::Relay
                    || (edge.power == Power::Read && edge.conveys.is_some());
                if signal && self.delisted == Some(edge.audience) {
                    // Older live Read signals still hide, but are grants, not reversible annotations.
                    let mut reversed_by = BTreeSet::new();
                    if edge.power == Power::Relay {
                        if reversals.is_none() {
                            reversals = Some(hive.revocation_signers(doc, edge.audience).await);
                        }
                        if let Some(signers) =
                            reversals.as_mut().and_then(|map| map.remove(&edge.id))
                        {
                            keys.extend(&signers);
                            reversed_by = signers;
                        }
                    }
                    hides.push(Hide { edge, reversed_by });
                } else if (root.is_some() && signal && edge.audience == self.drawer)
                    || (root.is_none() && supply)
                {
                    positives.push(edge);
                } else {
                    continue;
                }
                keys.insert(edge.issuer);
            }
            observed.push(Decisions {
                doc,
                root,
                shared,
                positives,
                hides,
            });
        }
        let keys = Vec::from_iter(keys);
        let current = editors(&keys, hive.standing(self.curators, &keys).await);
        for decisions in &mut observed {
            decisions
                .positives
                .retain(|edge| current.contains(&edge.issuer));
            decisions
                .hides
                .retain(|hide| current.contains(&hide.edge.issuer));
            for hide in &mut decisions.hides {
                hide.reversed_by.retain(|key| current.contains(key));
            }
        }
        observed
    }
}

fn editors(keys: &[Identifier], powers: Vec<Option<Power>>) -> BTreeSet<Identifier> {
    keys.iter()
        .copied()
        .zip(powers)
        .filter_map(|(id, power)| power.is_some_and(Power::is_editor).then_some(id))
        .collect()
}

impl Decisions {
    fn verdict(self, drawer: &[u8]) -> Verdict {
        let rooted = self.root.is_some();
        let kind = if rooted {
            EntryKind::Owned
        } else {
            EntryKind::Shared
        };
        Verdict {
            drawer: drawer.to_vec(),
            doc: self.doc,
            rooted,
            shared: self.shared,
            // Every replica chooses the same representative, independent of delivery order.
            listed: self
                .positives
                .iter()
                .map(|edge| edge.issuer)
                .min()
                .map(|signer| (kind, signer)),
            hidden: self
                .hides
                .into_iter()
                .filter(|h| h.reversed_by.is_empty())
                .map(|h| h.edge)
                .collect(),
        }
    }

    /// Run against the *actual* result of the membership change. A proxy may lose
    /// one seat while retaining its standing through a different group.
    async fn preserve(
        &self,
        after: &dyn AfterMembership,
        survivors: &BTreeSet<Identifier>,
        roles: Roles,
        out: &mut Vec<Annotation>,
    ) {
        let supported = self
            .positives
            .iter()
            .filter(|edge| survivors.contains(&edge.issuer));
        if let Some(root) = self.root {
            let mut accepted = false;
            for edge in supported {
                if edge.power == Power::Relay || after.conveys(edge.id).await.is_some() {
                    accepted = true;
                    break;
                }
            }
            if accepted && self.hides.is_empty() {
                return;
            }
            if after.conveys(root).await < Some(Power::Edit) {
                return;
            }
            if !accepted {
                out.push(Annotation::Relay {
                    subject: self.doc,
                    audience: roles.drawer,
                });
            }
        } else {
            // A supply backed by a departing seat is not ours to adopt. Check
            // actual post-cut conveyance, not just the supplier's job title.
            let mut live = false;
            for edge in supported {
                if after.conveys(edge.id).await >= Some(Power::Read) {
                    live = true;
                    break;
                }
            }
            if !live {
                return;
            }
        }
        let mut hidden = false;
        let mut still_hidden = false;
        for hide in &self.hides {
            let stays = survivors.contains(&hide.edge.issuer)
                && (hide.edge.power == Power::Relay || after.conveys(hide.edge.id).await.is_some());
            if hide.reversed_by.is_empty() {
                hidden = true;
                still_hidden |= stays;
            } else if stays && hide.reversed_by.is_disjoint(survivors) {
                out.push(Annotation::Reverse {
                    target: hide.edge.id,
                });
            }
        }
        if hidden && !still_hidden {
            out.push(Annotation::Relay {
                subject: self.doc,
                audience: roles.delisted.expect("a hide names Delisted"),
            });
        }
    }
}

impl Listing {
    /// A hosted realm does not install a human listing. Use the same live
    /// curator and delisting decisions without tracking it or following children.
    pub(in crate::keyline_drawers) async fn hosted_documents(
        &self,
        descriptor: &big_cabinet_core::drawer::node::DrawerDescriptor,
    ) -> Option<Vec<Identifier>> {
        let role = |kind| Identifier::from_bytes(descriptor.role(&kind)?.0).ok();
        let roles = Roles {
            drawer: Identifier::from_bytes(descriptor.drawer.0).ok()?,
            curators: role(RoleKind::Curators)?,
            shared: Some(role(RoleKind::Shared)?),
            delisted: Some(role(RoleKind::Delisted)?),
        };
        let mut docs = roles.supplies(&self.hive).await;
        for entry in &descriptor.roles {
            docs.remove(&Identifier::from_bytes(entry.node.0).ok()?);
        }
        Some(
            roles
                .observe(&self.hive, docs)
                .await
                .into_iter()
                .filter(|d| {
                    !d.positives.is_empty() && d.hides.iter().all(|h| !h.reversed_by.is_empty())
                })
                .map(|d| d.doc)
                .collect(),
        )
    }

    /// A lapsed row records neither a surviving route nor a delisting that outlived
    /// the route. Add decides what to sign from both, so ask the graph directly.
    pub(in crate::keyline_drawers) async fn judge(
        &self,
        drawer: &[u8],
        doc: Identifier,
    ) -> Result<Option<Verdict>, ListingError> {
        let about = self.hive.delegations_about(&[doc]).await;
        Ok(self.judge_docs(drawer, about).await?.pop())
    }

    pub(super) async fn judge_docs(
        &self,
        drawer: &[u8],
        docs: BTreeMap<Identifier, Vec<Delegated>>,
    ) -> Result<Vec<Verdict>, ListingError> {
        let Some(roles) = Roles::tracked(&self.nodes(drawer).await?) else {
            return Ok(Vec::new());
        };
        Ok(roles
            .observe(&self.hive, docs)
            .await
            .into_iter()
            .map(|d| d.verdict(drawer))
            .collect())
    }

    pub(super) async fn judge_drawer(&self, drawer: &[u8]) -> Result<Vec<Verdict>, ListingError> {
        self.judge_drawer_by(drawer, &self.nodes(drawer).await?)
            .await
    }

    /// Judge the drawer by `nodes`, which may not be the ones it is followed by yet.
    pub(super) async fn judge_drawer_by(
        &self,
        drawer: &[u8],
        nodes: &BTreeMap<String, Identifier>,
    ) -> Result<Vec<Verdict>, ListingError> {
        let Some(roles) = Roles::tracked(nodes) else {
            return Ok(Vec::new());
        };
        let mut docs = roles.supplies(&self.hive).await;
        for node in nodes.values() {
            docs.remove(node);
        }
        for row in sqlite::entries(&self.db, drawer.to_vec()).await? {
            docs.entry(identifier(&row.doc)).or_default();
        }
        Ok(roles
            .observe(&self.hive, docs)
            .await
            .into_iter()
            .map(|d| d.verdict(drawer))
            .collect())
    }
}

impl OpenDrawer {
    /// The writer rejects a changed certificate set before applying *any* step, so
    /// these reads and the membership inputs belong to the same successful cutoff.
    pub(in crate::keyline_drawers) async fn carry_forward(
        &self,
        batch: &mut MembershipBatch,
        version: Version,
        next: GroupKey,
    ) -> Result<(), crate::keyline_drawers::members::DrawerError> {
        let roles = Roles {
            drawer: node(self.reference().drawer.node()),
            shared: Some(node(self.role_node(RoleKind::Shared)?)),
            delisted: Some(node(self.role_node(RoleKind::Delisted)?)),
            curators: node(self.role_node(RoleKind::Curators)?),
        };
        let hive = self.hive();
        let docs = roles.supplies(hive).await;
        let mut observed = roles.observe(hive, docs).await;
        observed.retain(|d| !d.positives.is_empty() && (d.root.is_some() || !d.hides.is_empty()));
        let remover = Identifier::from(self.acting().steward);
        let mut keys = BTreeSet::from([remover]);
        for decisions in &observed {
            keys.extend(decisions.positives.iter().map(|edge| edge.issuer));
            for hide in &decisions.hides {
                keys.insert(hide.edge.issuer);
                keys.extend(&hide.reversed_by);
            }
        }
        let cutoff = Arc::new((Vec::from_iter(keys), observed));
        batch.annotate_at(version, move |after| {
            let cutoff = Arc::clone(&cutoff);
            Box::pin(async move {
                let (keys, observed) = &*cutoff;
                let survivors = editors(keys, after.standing(node(next), keys).await);
                if !survivors.contains(&remover) {
                    return None;
                }
                let mut out = Vec::new();
                for decisions in observed {
                    decisions.preserve(after, &survivors, roles, &mut out).await;
                }
                Some(out)
            })
        });
        Ok(())
    }
}
