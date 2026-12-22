//! Endorsements bind a proxy to a service doc. The doc (not its issuer's
//! enrollment status) is a first contact that can travel via another member.
use crate::hive::document_id;
use crate::keyline_drawers::dialer::Contact;
use crate::keyline_drawers::dialer::Demand;
use crate::keyline_drawers::host::HostError;
use crate::keyline_drawers::host::KeylineDrawers;
use crate::keyline_drawers::invites::doc_ops;
use crate::keyline_drawers::members::DrawerError;
use crate::keyline_drawers::members::OpenDrawer;
use big_cabinet_core::DocId;
use big_cabinet_core::anchoring::AnchorService;
use big_cabinet_core::dnode::DnodeAddress;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::AnchorBinding;
use big_cabinet_core::drawer::node::RoleKind;
use big_cabinet_core::invite::decode_b64url;
use big_hive::Reach;
use jiff::Timestamp;
use keyhive_core::contact_card::ContactCard;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use std::collections::BTreeMap;
use std::collections::BTreeSet;

// Bound work and dial fan-out from remote metadata. Repeated list elements
// (including concurrent endorsements) must never duplicate a Dialer reason.
const MAX_BINDINGS: usize = 32;

impl OpenDrawer {
    fn bindings(&self) -> impl Iterator<Item = &AnchorBinding> {
        let mut seen = BTreeSet::new();
        self.descriptor()
            .anchors
            .iter()
            .take(MAX_BINDINGS)
            .filter(move |binding| seen.insert((binding.proxy, &binding.service)))
    }

    /// Endorse only after receiving and checking the service over an existing
    /// path. No address, private allowance or management identity is copied.
    pub async fn endorse_anchor(
        &mut self,
        proxy: GroupKey,
        service: DocId,
        now: i64,
    ) -> Result<(), HostError> {
        self.administered(RoleKind::Owners).await?;
        let binding = AnchorBinding {
            proxy,
            service,
            extra: Default::default(),
        };
        if self.contact(&binding, now).await?.is_none() {
            return Err(DrawerError::Unreadable.into());
        }
        let mut next = self.descriptor().clone();
        if let Some(old) = next.anchors.iter_mut().find(|a| a.proxy == proxy) {
            if old.service == binding.service {
                return Ok(());
            }
            old.service = binding.service;
        } else {
            if next.anchors.len() >= MAX_BINDINGS {
                return Err(DrawerError::Descriptor("too many anchor endorsements".into()).into());
            }
            next.anchors.push(binding);
        }
        self.commit_rewriting(None, next).await?;
        Ok(())
    }

    /// This removes a recommendation, not an independently granted seat.
    pub async fn withdraw_anchor(&mut self, proxy: GroupKey) -> Result<(), HostError> {
        self.administered(RoleKind::Owners).await?;
        let mut next = self.descriptor().clone();
        next.anchors.retain(|a| a.proxy != proxy);
        if next != *self.descriptor() {
            self.commit_rewriting(None, next).await?;
        }
        Ok(())
    }

    pub async fn anchor_contacts(&self, now: i64) -> Result<Vec<AnchorService>, HostError> {
        let mut contacts = Vec::new();
        for binding in self.bindings() {
            if let Some(service) = self.contact(binding, now).await? {
                contacts.push(service);
            }
        }
        Ok(contacts)
    }

    async fn contact(
        &self,
        binding: &AnchorBinding,
        now: i64,
    ) -> Result<Option<AnchorService>, HostError> {
        let hive = self.hive();
        let role = |kind| Identifier::from_bytes(self.descriptor().role(&kind)?.0).ok();
        let (Some(meta), Some(relays), Ok(proxy), Ok(document), Ok(root), Ok(descriptor)) = (
            role(RoleKind::Meta),
            role(RoleKind::Relays),
            Identifier::from_bytes(binding.proxy.0),
            document_id(&binding.service),
            Identifier::from_bytes(self.reference().drawer.node().0),
            document_id(&self.reference().descriptor),
        ) else {
            return Ok(None);
        };
        let doc = Identifier::from(document);
        let descriptor = Identifier::from(descriptor);
        let grants = hive.delegations_about(&[doc, descriptor]).await;
        let rooted = |id, audience, power| {
            grants[&id]
                .iter()
                .any(|g| g.issuer == id && g.audience == audience && g.conveys == Some(power))
        };
        if !rooted(descriptor, meta, Power::Edit)
            || !rooted(doc, proxy, Power::Edit)
            || !rooted(doc, meta, Power::Read)
            || grants[&doc]
                .iter()
                .any(|g| g.conveys >= Some(Power::Edit) && g.audience != proxy)
            || hive.agent_access_on(self.acting().device.into(), doc).await < Some(Power::Read)
        {
            tracing::debug!(
                ?proxy,
                descriptor_root = rooted(descriptor, meta, Power::Edit),
                editor = rooted(doc, proxy, Power::Edit),
                audience = rooted(doc, meta, Power::Read),
                "anchor root or reader not verified"
            );
            return Ok(None);
        }
        let Some(service) =
            doc_ops::read_hydrated(
                hive,
                &binding.service,
                |history| match doc_ops::read_datum::<AnchorService>(history, "main") {
                    Ok(value) => Ok(value),
                    Err(error) => {
                        tracing::debug!(%error, "ignoring malformed anchor service");
                        Ok(None)
                    }
                },
            )
            .await?
            .flatten()
        else {
            return Ok(None);
        };
        if service.proxy != binding.proxy
            || service.drawer != self.reference().drawer.node()
            || service.service != "ciphertext"
            || service.expires_at_ms <= now
            || Timestamp::from_millisecond(service.expires_at_ms).is_err()
            || service.device_card.len() > 64 * 1024
            || service.routes.is_empty()
            || service.routes.len() > 8
            || service
                .routes
                .iter()
                .any(|s| s.len() > 8192 || s.parse::<DnodeAddress>().is_err())
        {
            return Ok(None);
        }
        let Ok(bytes) = decode_b64url(&service.device_card) else {
            return Ok(None);
        };
        let Ok(card) = ContactCard::from_bytes(&bytes) else {
            return Ok(None);
        };
        let device = Identifier::from(card.id());
        let direct = hive
            .members_of(&[proxy, relays, root, meta], Reach::Direct)
            .await;
        let edge = |resource, subject| direct.get(&resource).and_then(|m| m.get(&subject)).copied();
        if edge(proxy, device) != Some(Power::Edit)
            || edge(relays, proxy) != Some(Power::Read)
            || edge(root, relays) != Some(Power::Relay)
            || edge(meta, relays) != Some(Power::Read)
            || hive.agent_access_on(device, root).await != Some(Power::Relay)
            || hive.agent_access_on(device, doc).await != Some(Power::Edit)
        {
            tracing::debug!(?proxy,?device, membership=?edge(proxy,device), seat=?edge(relays,proxy), root=?edge(root,relays), meta=?edge(meta,relays), "anchor standing not verified");
            return Ok(None);
        }
        Ok(Some(service))
    }
}

/// Metadata reads move the Hub too. Cache by certificate and stored head
/// revisions; never let an open/read/close wake schedule the same read again.
#[derive(Default)]
pub(in crate::keyline_drawers) struct Discovery {
    version: Option<keyline::contract::Version>,
    realms: Vec<crate::keyline_drawers::realm::RealmEntry>,
    heads: BTreeMap<DocId, Option<big_hive::DocHeadState>>,
    contacts: Vec<Demand>,
}
impl Discovery {
    pub(in crate::keyline_drawers) async fn demands(
        &mut self,
        drawers: &KeylineDrawers,
        now: Timestamp,
    ) -> Result<Vec<Demand>, HostError> {
        let hive = drawers.hive();
        let version = hive.certificate_version().await;
        let entries = drawers.realm_entries().await?;
        let head = async |id: &DocId| {
            let doc = document_id(id).ok()?;
            hive.doc_head_state(&doc).await
        };
        let mut heads = BTreeMap::new();
        for entry in &entries {
            heads.insert(entry.descriptor.clone(), head(&entry.descriptor).await);
        }
        for id in self.heads.keys() {
            if !heads.contains_key(id) {
                heads.insert(id.clone(), head(id).await);
            }
        }
        if self.version != Some(version) || self.realms != entries || self.heads != heads {
            self.realms = entries;
            self.contacts.clear();
            self.heads.clear();
            self.version = Some(version);
            for entry in &self.realms {
                self.heads
                    .insert(entry.descriptor.clone(), heads[&entry.descriptor]);
                if entry.lapsed_at.is_some() {
                    continue;
                }
                let drawer = match OpenDrawer::open(hive, entry.realm, entry.reference()).await {
                    Ok(drawer) => drawer,
                    Err(
                        DrawerError::Absent
                        | DrawerError::Unreadable
                        | DrawerError::NotADescriptor
                        | DrawerError::Descriptor(_),
                    ) => continue,
                    Err(e) => return Err(e.into()),
                };
                for binding in drawer.bindings() {
                    let id = &binding.service;
                    self.heads.insert(id.clone(), head(id).await);
                    if let Some(service) = drawer.contact(binding, now.as_millisecond()).await? {
                        self.contacts.push(Demand {
                            id: format!("host:{}:{}", entry.realm.drawer, id),
                            local: GroupKey(entry.realm.device.to_bytes()),
                            contact: Contact {
                                addresses: service
                                    .routes
                                    .iter()
                                    .map(|route| route.parse().unwrap())
                                    .collect(),
                                card: decode_b64url(&service.device_card).unwrap(),
                            },
                            expires_at: Some(
                                Timestamp::from_millisecond(service.expires_at_ms).unwrap(),
                            ),
                        });
                    }
                }
            }
        }
        Ok(self.contacts.clone())
    }
}
