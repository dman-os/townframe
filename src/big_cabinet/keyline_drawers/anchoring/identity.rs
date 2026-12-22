//! A hosted realm is not installed in the human realm table. Its durable binding
//! lives with the commitment; boot must not start the ordinary drawer follower.
use super::Enrollment;
use super::Error;
use super::Phase;
use super::Store;
use crate::hive::Founding;
use crate::hive::Hive;
use crate::hive::doc_id;
use crate::hive::document_id;
use crate::keyline_drawers::found;
use crate::keyline_drawers::host::Admission;
use crate::keyline_drawers::host::HostError;
use crate::keyline_drawers::host::KeylineDrawers;
use crate::keyline_drawers::invites::doc_ops;
use crate::keyline_drawers::listing::sqlite;
use crate::keyline_drawers::members::DrawerError;
use crate::keyline_drawers::members::OpenDrawer;
use crate::keyline_drawers::realm::Realm;
use crate::keyline_drawers::realm::realm_of;
use big_cabinet_core::DocId;
use big_cabinet_core::anchoring::AnchorService;
use big_cabinet_core::drawer::node::RoleKind;
use big_cabinet_core::invite::encode_b64url;
use big_hive::Plan;
use big_hive::Principal;
use big_hive::Reach;
use big_hive::coordinator::PlanError;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use std::sync::Arc;

/// The node's hosting actor owns this coordinator and serializes provisioning.
/// Conditional rows also fence retries against another process or withdrawal.
pub struct Hosting {
    drawers: Arc<KeylineDrawers>,
    store: Store,
}

fn failed(error: PlanError<Error, Error>) -> Error {
    match error {
        PlanError::Rows(err) => err,
        other => Error::Identity(format!("{other:?}")),
    }
}

impl Hosting {
    pub fn new(drawers: Arc<KeylineDrawers>) -> Self {
        Self {
            store: Store::for_drawers(&drawers),
            drawers,
        }
    }

    async fn slot(&self, row: &Enrollment, now: i64) -> Result<sqlite::AnchorRealmRow, Error> {
        let tx = self.store.db.begin_write().await?;
        sqlite::expire_anchors(&tx, now).await?;
        let current = sqlite::anchor_enrollment(&tx, row.id.to_vec())
            .await?
            .map(Enrollment::from);
        let slot =
            sqlite::anchor_realm(&tx, row.request.reference.drawer.node().0.to_vec()).await?;
        tx.commit().await?;
        if current.as_ref() != Some(row) || matches!(row.phase, Phase::Expired | Phase::Withdrawn) {
            return Err(Error::Conflict);
        }
        Ok(slot.expect("a reserved enrollment references its realm"))
    }

    /// The caller publishes only this device, in restricted mode. Minting standalone
    /// keys with `served=false` also keeps them off the ordinary boot-time serve list.
    pub async fn offer(&mut self, row: &Enrollment, now: i64) -> Result<Admission, Error> {
        let slot = self.slot(row, now).await?;
        let hive = self.drawers.hive();
        let drawer = row.request.reference.drawer;
        let realm = if let Some(proxy) = slot.proxy {
            realm_of(
                &drawer.node().0,
                &proxy,
                &slot.steward.unwrap(),
                &slot.device.unwrap(),
            )
        } else {
            let realms = self.drawers.realms();
            let steward = realms
                .mint_invite_individual(hive, false)
                .await
                .map_err(HostError::from)
                .map_err(Box::new)?;
            let device = realms
                .mint_invite_individual(hive, false)
                .await
                .map_err(HostError::from)
                .map_err(Box::new)?;
            let reservation = hive.reserve_group();
            let group = found::key(reservation.id());
            let mut plan = Plan::<_, Error>::new(hive);
            plan.memberships(
                steward,
                found::proxy_membership(&reservation, steward, device),
            );
            let (realm, id, version) = (row.realm, row.id, row.version);
            plan.with_rows(move |tx| {
                Box::pin(async move {
                    let changed = sqlite::found_anchor_proxy(
                        tx,
                        group.0.to_vec(),
                        Identifier::from(steward).to_bytes().to_vec(),
                        Identifier::from(device).to_bytes().to_vec(),
                        realm.to_vec(),
                        id.to_vec(),
                        version,
                    )
                    .await?;
                    if changed.rows_affected != 1 {
                        return Err(Error::Conflict);
                    }
                    Ok(())
                })
            });
            hive.write_docs(plan).await.map_err(failed)?;
            Realm {
                drawer,
                group,
                steward,
                device,
            }
        };
        self.drawers.register_steward(realm.steward);
        // Only export the founding graph once, while this realm is still
        // unreachable. Later the same export would also follow drawer grants.
        if let Some(proof) = slot.proof {
            return Ok(Admission {
                group: realm.group,
                card: hive.local_keyhive_contact_card(realm.device).await,
                proof: serde_json::from_str(&proof).unwrap(),
            });
        }
        let admission = Admission::of(hive, &realm).await;
        let saved = sqlite::keep_anchor_proof(
            &self.store.db,
            serde_json::to_string(&admission.proof).unwrap(),
            row.realm.to_vec(),
        )
        .await?;
        if saved.rows_affected == 0 {
            return Err(Error::Conflict);
        }
        Ok(admission)
    }

    /// Only take this drawer's listed entries, not everything reachable with Relay.
    /// The main inventory must be a direct metadata root, not just a readable ID.
    pub async fn history(
        &self,
        row: &Enrollment,
        device: Identifier,
        service: &DocId,
    ) -> Result<(std::collections::BTreeSet<[u8; 32]>, DocId), Error> {
        use big_cabinet_core::drawer::node::DrawerDescriptor;
        use big_cabinet_core::drawer::node::MAIN_INVENTORY;
        let hive = self.drawers.hive();
        let reference = &row.request.reference;
        let descriptor = doc_ops::read_hydrated(hive, &reference.descriptor, |doc| {
            doc_ops::read_datum::<DrawerDescriptor>(doc, "main")
        })
        .await
        .map_err(Box::new)?
        .flatten()
        .ok_or(Error::Standing)?;
        if descriptor.drawer != reference.drawer.node() {
            return Err(Error::Standing);
        }
        let main = descriptor.inventory(MAIN_INVENTORY).ok_or(Error::Terms)?;
        let mut documents = std::collections::BTreeSet::new();
        for doc in [&reference.descriptor, service, main] {
            let id = document_id(doc).map_err(|_| Error::Terms)?;
            documents.insert(id.to_bytes());
        }
        let meta = Identifier::from_bytes(descriptor.role(&RoleKind::Meta).ok_or(Error::Terms)?.0)
            .map_err(|_| Error::Terms)?;
        let inventory = Identifier::from(document_id(main).map_err(|_| Error::Terms)?);
        if !hive.supplies_into(meta).await.iter().any(|edge| {
            edge.issuer == inventory
                && edge.subject == inventory
                && edge.conveys == Some(Power::Edit)
        }) || hive.agent_access_on(device, inventory).await != Some(Power::Read)
        {
            return Err(Error::Standing);
        }
        for subject in self
            .drawers
            .listing()
            .hosted_documents(&descriptor)
            .await
            .ok_or(Error::Terms)?
        {
            if hive.agent_access_on(device, subject).await != Some(Power::Relay) {
                return Err(Error::Standing);
            }
            documents.insert(subject.to_bytes());
            if documents.len() > row.request.limits.objects as usize {
                return Err(Error::Capacity);
            }
        }
        if documents.len() > row.request.limits.objects as usize {
            return Err(Error::Capacity);
        }
        Ok((documents, main.clone()))
    }

    /// Called on grant delivery and recovery, not driven by the completion RPC.
    /// None means bootstrap has not supplied the descriptor or its standing yet.
    pub async fn reconcile(
        &mut self,
        row: &Enrollment,
        routes: &[String],
        now: i64,
    ) -> Result<Option<DocId>, Error> {
        let slot = self.slot(row, now).await?;
        let Some(proxy) = slot.proxy else {
            return Ok(None);
        };
        let reference = &row.request.reference;
        let realm = realm_of(
            &reference.drawer.node().0,
            &proxy,
            &slot.steward.unwrap(),
            &slot.device.unwrap(),
        );
        let hive = self.drawers.hive();
        let drawer = match OpenDrawer::open(hive, realm, reference.clone()).await {
            Ok(drawer) => drawer,
            Err(DrawerError::Absent | DrawerError::Unreadable) => return Ok(None),
            Err(e) => return Err(Error::Host(Box::new(e.into()))),
        };
        let meta = verify(&drawer).await?;
        if routes.is_empty() || routes.iter().any(String::is_empty) {
            return Err(Error::Terms);
        }
        let preparing = if row.phase == Phase::Reserved {
            self.store.prepare(row, now).await?
        } else {
            row.clone()
        };
        let card = hive.local_keyhive_contact_card(realm.device).await;
        let mut service = AnchorService {
            drawer: realm.drawer.node(),
            proxy: realm.group,
            device_card: encode_b64url(&card.to_bytes()),
            routes: routes.to_vec(),
            service: "ciphertext".into(),
            expires_at_ms: sqlite::anchor_service_deadline(
                &self.store.db,
                row.request.expires_at_ms,
                row.realm.to_vec(),
            )
            .await?,
            extra: Default::default(),
        };
        let doc = if let Some(doc) = slot.service {
            let doc = DocId::new(doc);
            let previous = doc_ops::read_hydrated(hive, &doc, |history| {
                doc_ops::read_datum::<AnchorService>(history, "main")
            })
            .await
            .map_err(Box::new)?
            .flatten()
            .ok_or(Error::Standing)?;
            if previous.proxy != realm.group || previous.drawer != realm.drawer.node() {
                return Err(Error::Standing);
            }
            service.extra = previous.extra.clone();
            if previous != service {
                doc_ops::edit_hydrated(hive, &doc, realm.device, move |tx| {
                    doc_ops::write_datum(tx, "main", &service)
                })
                .await
                .map_err(Box::new)?;
            }
            doc
        } else {
            found_service(hive, &preparing, realm, meta, &service).await?
        };
        if preparing.phase == Phase::Preparing {
            self.store.activate(&preparing, now).await?;
        }
        Ok(Some(doc))
    }
}

/// An effective Read on metadata alone could come from an unrelated direct
/// grant. Check the exact role edge and both local keys as well as the group.
pub(in crate::keyline_drawers) async fn verify(drawer: &OpenDrawer) -> Result<Identifier, Error> {
    let realm = drawer.acting();
    let hive = drawer.hive();
    let role = |kind| {
        drawer
            .role_node(kind)
            .ok()
            .and_then(|key| Identifier::from_bytes(key.0).ok())
            .ok_or(Error::Standing)
    };
    let proxy = Identifier::from_bytes(realm.group.0).unwrap();
    let relays = role(RoleKind::Relays)?;
    let meta = role(RoleKind::Meta)?;
    let managers = role(RoleKind::ManagerMeta)?;
    let root = Identifier::from_bytes(realm.drawer.node().0).map_err(|_| Error::Standing)?;
    let descriptor =
        Identifier::from(document_id(&drawer.reference().descriptor).map_err(|_| Error::Standing)?);
    let custody =
        Identifier::from(document_id(drawer.manager_meta_doc()).map_err(|_| Error::Standing)?);
    let device = Identifier::from(realm.device);
    let steward = Identifier::from(realm.steward);
    let direct = hive
        .members_of(&[proxy, relays, root, meta], Reach::Direct)
        .await;
    let edge = |resource, subject| {
        direct
            .get(&resource)
            .and_then(|members| members.get(&subject))
            .copied()
    };
    if edge(proxy, device) != Some(Power::Edit)
        || edge(proxy, steward) != Some(Power::Admin)
        || edge(relays, proxy) != Some(Power::Read)
        || edge(root, relays) != Some(Power::Relay)
        || edge(root, descriptor) != Some(Power::Relay)
        || edge(meta, relays) != Some(Power::Read)
    {
        return Err(Error::Standing);
    }
    for (resource, expected) in [
        (root, Some(Power::Relay)),
        (descriptor, Some(Power::Read)),
        (meta, Some(Power::Read)),
        (managers, None),
        (custody, None),
    ] {
        for principal in [proxy, device, steward] {
            if hive.agent_access_on(principal, resource).await != expected {
                return Err(Error::Standing);
            }
        }
    }
    Ok(meta)
}

async fn found_service(
    hive: &Arc<Hive>,
    row: &Enrollment,
    realm: Realm,
    meta: Identifier,
    service: &AnchorService,
) -> Result<DocId, Error> {
    let reservation = hive.reserve_doc();
    let doc = doc_id(reservation.id());
    let proxy = Identifier::from_bytes(realm.group.0).unwrap();
    let history = doc_ops::stage_datum("main", service).map_err(Error::Identity)?;
    let mut plan = Plan::<_, Error>::new(hive);
    plan.found(
        realm.steward,
        Founding::new()
            .rooted(vec![
                (Principal::Id(proxy), Power::Edit),
                (Principal::Id(meta), Power::Read),
            ])
            .with_history(history)
            .reserved(&reservation)
            .into_new_doc(),
    )
    .map_err(|e| Error::Identity(e.to_string()))?;
    let (slot, id, version) = (row.realm, row.id, row.version);
    let bytes = doc.as_bytes().to_vec();
    plan.with_rows(move |tx| {
        let bytes = bytes.clone();
        Box::pin(async move {
            let changed =
                sqlite::found_anchor_service(tx, bytes, slot.to_vec(), id.to_vec(), version)
                    .await?;
            if changed.rows_affected != 1 {
                return Err(Error::Conflict);
            }
            Ok(())
        })
    });
    hive.write_docs(plan).await.map_err(failed)?;
    Ok(doc)
}
