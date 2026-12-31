//! Voluntary anchors (ADR 080). A Shared supply makes a document a candidate,
//! not an endorsement. Neither the listing nor a manager can speak for a proxy.
use std::collections::BTreeSet;
use std::sync::Arc;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumReference;
use big_cabinet_core::DocId;
use big_cabinet_core::ReferenceDocId;
use big_cabinet_core::anchoring::DrawerAnchor;
use big_cabinet_core::anchoring::NodeTicket;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::dnode::DnodeAddress;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::RoleKind;
use big_cabinet_core::invite::decode_b64url;
use big_cabinet_core::invite::encode_b64url;
use big_hive::Reach;
use big_hive::certificates::Delegated;
use jiff::Timestamp;
use keyhive_core::contact_card::ContactCard;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::Error;
use crate::doc::gate::Gate;
use crate::doc::gate::Verdict;
use crate::hive::Hive;
use crate::hive::document_id;
use crate::index::datum_set::DatumRoute;
use crate::keyline_drawers::dialer::Contact;
use crate::keyline_drawers::dialer::Demand;
use crate::keyline_drawers::host::HostError;
use crate::keyline_drawers::host::KeylineDrawers;
use crate::keyline_drawers::invites::doc_ops;
use crate::keyline_drawers::members::OpenDrawer;
use crate::keyline_drawers::realm::Realm;
use crate::keyline_drawers::signed;

mod follow;
pub use follow::discover;

mod publish;
pub use publish::announce;
pub(in crate::keyline_drawers::anchoring) use publish::announce_hosted;

#[cfg(test)]
mod tests;

const MAX_NODES: usize = 8;
const MAX_ADDRESSES: usize = 8;

fn addresses(values: &[String]) -> Option<Vec<DnodeAddress>> {
    if values.is_empty() || values.len() > MAX_ADDRESSES {
        return None;
    }
    values
        .iter()
        .map(|s| {
            if s.len() > 8192 {
                return None;
            }
            s.parse().ok()
        })
        .collect()
}

// Index presence only says that a slot exists. Verify and hydrate the *same*
// snapshot; pending, malformed, removed and unsigned values all withdraw it.
async fn read<T: DatumMember + serde::de::DeserializeOwned + Send + 'static>(
    hive: &Arc<Hive>,
    route: &DatumRoute,
) -> Result<Option<T>, HostError> {
    let key = route.datum_key.clone();
    if key.tag().as_str() != T::ID || document_id(&route.doc_id).is_err() {
        return Ok(None);
    }
    Ok(doc_ops::read_hydrated(hive, &route.doc_id, move |doc| {
        let Verdict::Accepted {
            native: Some(_), ..
        } = Gate::new(doc, &doc.get_heads()).verify(&key)
        else {
            return Ok(None);
        };
        // Slots are bytes, not necessarily UTF-8. Hydrate the exact canonical
        // key we just verified rather than reconstructing it from display text.
        use automerge::ReadDoc;
        let Some((_, datums)) = doc
            .get(automerge::ROOT, "datums")
            .map_err(|e| e.to_string())?
        else {
            return Ok(None);
        };
        let value = big_cabinet_core::datum::hydrate_value(
            doc,
            &datums,
            key.to_string().as_str().into(),
            crate::schema::core_schema(T::ID).compiled(),
        );
        Ok(value
            .ok()
            .and_then(|value| serde_json::from_value(value).ok()))
    })
    .await?
    .flatten())
}

fn root(edges: &[Delegated], audience: Identifier, power: Power) -> bool {
    edges
        .iter()
        .any(|g| g.issuer == g.subject && g.audience == audience && g.conveys == Some(power))
}

#[derive(PartialEq, Eq)]
struct Scope {
    realm: Realm,
    drawer: Identifier,
    shared: Identifier,
    clear_meta: Identifier,
    roles: BTreeSet<Identifier>,
}

impl Scope {
    async fn new(open: &OpenDrawer) -> Option<Self> {
        let realm = *open.acting();
        if realm.drawer != open.reference().drawer {
            return None;
        }
        let drawer = Identifier::from_bytes(realm.drawer.node().0).ok()?;
        let descriptor = Identifier::from(document_id(&open.reference().descriptor).ok()?);
        let role = |kind| Identifier::from_bytes(open.descriptor().role(&kind)?.0).ok();
        let shared = role(RoleKind::Shared)?;
        let clear_meta = role(RoleKind::ClearMeta)?;
        let roles = open
            .descriptor()
            .roles
            .iter()
            .map(|entry| Identifier::from_bytes(entry.node.0).ok())
            .collect::<Option<BTreeSet<_>>>()?;
        let hive = open.hive();
        let grants = hive.delegations_about(&[drawer, descriptor, shared]).await;
        if shared == clear_meta
            || shared == drawer
            || !grants[&drawer]
                .iter()
                .any(|edge| edge.audience == descriptor && edge.conveys == Some(Power::Relay))
            || !root(&grants[&descriptor], clear_meta, Power::Read)
            || !root(&grants[&shared], drawer, Power::Edit)
            || grants[&shared]
                .iter()
                .any(|edge| edge.audience != drawer && edge.conveys >= Some(Power::Read))
        {
            return None;
        }
        let scope = Self {
            realm,
            drawer,
            shared,
            clear_meta,
            roles,
        };
        let local = Identifier::from_bytes(realm.group.0).ok()?;
        scope
            .participant(hive, local, realm.device.into())
            .await
            .then_some(scope)
    }

    async fn participant(&self, hive: &Hive, proxy: Identifier, device: Identifier) -> bool {
        if self.roles.contains(&proxy) || self.drawer == proxy || device == proxy {
            return false;
        }
        let direct = hive.members_of(&[proxy], Reach::Direct).await;
        direct.get(&proxy).and_then(|members| members.get(&device)) == Some(&Power::Edit)
            && hive
                .standing(self.drawer, &[proxy, device])
                .await
                .into_iter()
                .all(|p| p >= Some(Power::Relay))
    }

    // A second editor (including a manager who granted the proxy Edit) can
    // fabricate an offer. A supply signed by that manager isn't a root either.
    fn publisher(&self, edges: &[Delegated]) -> Option<Identifier> {
        if !root(edges, self.shared, Power::Read) {
            return None;
        }
        let proxy = edges
            .iter()
            .find(|g| g.issuer == g.subject && g.conveys == Some(Power::Edit))?
            .audience;
        if edges.iter().any(|g| {
            // Even a now-revoked co-founder could have written the history.
            (g.power >= Power::Edit
                && g.audience != proxy
                && (g.issuer == g.subject || g.conveys >= Some(Power::Edit)))
                || (g.conveys >= Some(Power::Read) && g.audience == self.clear_meta)
        }) {
            return None;
        }
        Some(proxy)
    }

    async fn owned(&self, hive: &Hive, doc: &DocId, proxy: Identifier) -> bool {
        let Ok(document) = document_id(doc) else {
            return false;
        };
        let id = Identifier::from(document);
        let grants = hive.delegations_about(&[id]).await;
        self.publisher(&grants[&id]) == Some(proxy)
            && hive.agent_access_on(self.realm.device.into(), id).await >= Some(Power::Read)
    }

    async fn resolve(
        &self,
        hive: &Arc<Hive>,
        route: &DatumRoute,
        now: Timestamp,
    ) -> Result<Vec<(DatumReference, Demand)>, HostError> {
        if hive
            .agent_access_on(self.realm.device.into(), self.drawer)
            .await
            < Some(Power::Read)
        {
            // A relay may carry other announcements. A separate local reader
            // of the same document must not turn it into a relay's dial.
            return Ok(vec![]);
        }
        let Some(anchor) = read::<DrawerAnchor>(hive, route).await? else {
            return Ok(vec![]);
        };
        let Ok(proxy) = Identifier::from_bytes(anchor.member.0) else {
            return Ok(vec![]);
        };
        if anchor.drawer != self.realm.drawer.node()
            || anchor.expires_at <= now
            || anchor.nodes.is_empty()
            || anchor.nodes.len() > MAX_NODES
            || !self.owned(hive, &route.doc_id, proxy).await
        {
            return Ok(vec![]);
        }
        let mut seen = BTreeSet::new();
        let mut demands = Vec::new();
        for reference in anchor.nodes {
            let target = DatumRoute {
                doc_id: reference.document().resolve(&route.doc_id),
                datum_key: reference.key().clone(),
            };
            if !reference.heads().is_empty()
                || target.datum_key.tag().as_str() != NodeTicket::ID
                || (target.doc_id != route.doc_id && !self.owned(hive, &target.doc_id, proxy).await)
            {
                return Ok(vec![]);
            }
            let Some(node) = read::<NodeTicket>(hive, &target).await? else {
                return Ok(vec![]);
            };
            if node.contact_card.len() > 64 * 1024 {
                return Ok(vec![]);
            }
            let (Ok(card), Some(addresses)) = (
                decode_b64url(&node.contact_card),
                addresses(&node.addresses),
            ) else {
                return Ok(vec![]);
            };
            let Ok(contact) = ContactCard::from_bytes(&card) else {
                return Ok(vec![]);
            };
            let device = Identifier::from(contact.id());
            if !self.participant(hive, proxy, device).await {
                return Ok(vec![]);
            }
            if device == Identifier::from(self.realm.device) || !seen.insert(device) {
                continue;
            }
            let via =
                DatumReference::new(ReferenceDocId::Concrete(target.doc_id), target.datum_key);
            demands.push((
                via,
                Demand {
                    discover_devices: false,
                    id: format!(
                        "anchor:{}:{}:{}:{}",
                        self.realm.drawer,
                        route.doc_id,
                        route.datum_key,
                        GroupKey(device.to_bytes())
                    ),
                    local: GroupKey(self.realm.device.to_bytes()),
                    contact: Contact { card, addresses },
                    expires_at: Some(anchor.expires_at),
                },
            ));
        }
        Ok(demands)
    }
}
