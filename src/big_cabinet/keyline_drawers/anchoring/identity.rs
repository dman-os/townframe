//! A hosted realm is not installed in the human realm table. Its durable binding
//! lives with the commitment; boot must not start the ordinary drawer follower.
use std::sync::Arc;

use big_cabinet_core::DocId;
use big_cabinet_core::drawer::node::RoleKind;
use big_hive::Plan;
use big_hive::Reach;
use big_hive::coordinator::PlanError;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::Enrollment;
use super::Error;
use super::Phase;
use super::Store;
use crate::hive::document_id;
use crate::keyline_drawers::followed::sqlite;
use crate::keyline_drawers::found;
use crate::keyline_drawers::host::Admission;
use crate::keyline_drawers::host::HostError;
use crate::keyline_drawers::host::KeylineDrawers;
use crate::keyline_drawers::host::repository;
use crate::keyline_drawers::invites::doc_ops;
use crate::keyline_drawers::members::DrawerError;
use crate::keyline_drawers::members::OpenDrawer;
use crate::keyline_drawers::realm::Realm;
use crate::keyline_drawers::realm::realm_of;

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
        let current = self.store.status(row.caller, row.id, now).await?;
        if &current != row || matches!(row.phase, Phase::Expired | Phase::Withdrawn) {
            return Err(Error::Conflict);
        }
        sqlite::anchor_realm(
            &self.store.db,
            row.request.reference.drawer.node().0.to_vec(),
        )
        .await?
        .filter(|slot| slot.realm == row.realm)
        .ok_or(Error::Conflict)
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
            let realm = row.realm;
            plan.with_rows(move |tx| {
                Box::pin(async move {
                    let changed = sqlite::found_anchor_proxy(
                        tx,
                        group.0.to_vec(),
                        Identifier::from(steward).to_bytes().to_vec(),
                        Identifier::from(device).to_bytes().to_vec(),
                        realm.to_vec(),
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

    /// A last withdrawal must shorten the announcement too. Check the signed
    /// records under the writer lock: replay can deliver one party's ending
    /// before another party's still-live reason for the very same proxy.
    pub async fn retire(&mut self, realm: [u8; 16], now: i64) -> Result<(), Error> {
        use big_cabinet_core::DatumKey;
        use big_cabinet_core::anchoring::DrawerAnchor;
        use big_cabinet_core::datum::DatumMember;
        let _writer = self.drawers.agreement_writer.acquire().await.unwrap();
        let Some(slot) = sqlite::anchor_publication(&self.store.db, realm.to_vec()).await? else {
            return Ok(());
        };
        let doc = DocId::new(slot.service);
        let Some(mut anchor) = doc_ops::read_hydrated(self.drawers.hive(), &doc, |history| {
            doc_ops::read_datum::<DrawerAnchor>(history, "main")
        })
        .await
        .map_err(Box::new)?
        .flatten() else {
            return Ok(());
        };
        if anchor.expires_at.as_millisecond() <= now
            || self
                .store
                .live(now)
                .await?
                .iter()
                .any(|row| row.realm == realm && row.phase == Phase::Active)
        {
            return Ok(());
        }
        anchor.expires_at = jiff::Timestamp::from_millisecond(now).map_err(|_| Error::Terms)?;
        let key = DatumKey::from_text(DrawerAnchor::ID, "main").unwrap();
        crate::keyline_drawers::signed::edit(
            self.drawers.hive(),
            crate::keyline_drawers::realm::individual_of(&slot.device),
            &doc,
            vec![(key, serde_json::to_value(anchor).unwrap())],
        )
        .await
        .map_err(Error::Identity)
    }

    /// Only take what this drawer lists and conveys to its relays, not everything reachable with
    /// Relay. The main inventory must be a direct metadata root, not just a readable ID, and the
    /// member list a root of the drawer's that this device carries without reading. The rosters are
    /// part of the history, and are read to know what else is.
    pub async fn history(
        &self,
        row: &Enrollment,
        device: Identifier,
        service: &DocId,
    ) -> Result<(std::collections::BTreeSet<[u8; 32]>, DocId), Error> {
        use big_cabinet_core::drawer::node::MAIN_INVENTORY;
        let hive = self.drawers.hive();
        let reference = &row.request.reference;
        let slot = sqlite::anchor_realm(&self.store.db, reference.drawer.node().0.to_vec())
            .await?
            .filter(|slot| slot.realm == row.realm)
            .ok_or(Error::Conflict)?;
        let realm = realm_of(
            &reference.drawer.node().0,
            &slot.proxy.ok_or(Error::Standing)?,
            &slot.steward.expect("a founded proxy has its steward"),
            &slot.device.expect("a founded proxy has its device"),
        );
        let open = match OpenDrawer::open(hive, realm, reference.clone()).await {
            Ok(open) => open,
            Err(DrawerError::Absent | DrawerError::Unreadable | DrawerError::NotADescriptor) => {
                return Err(Error::Standing);
            }
            Err(err) => return Err(Error::Host(Box::new(err.into()))),
        };
        let descriptor = open.descriptor();
        let main = descriptor.inventory(MAIN_INVENTORY).ok_or(Error::Terms)?;
        let mut documents = std::collections::BTreeSet::new();
        for doc in [
            &reference.descriptor,
            service,
            main,
            &descriptor.member_list,
        ] {
            let id = document_id(doc).map_err(|_| Error::Terms)?;
            documents.insert(id.to_bytes());
        }
        let clear_meta =
            Identifier::from_bytes(descriptor.role(&RoleKind::ClearMeta).ok_or(Error::Terms)?.0)
                .map_err(|_| Error::Terms)?;
        let drawer = Identifier::from_bytes(descriptor.drawer.0).map_err(|_| Error::Terms)?;
        for (doc, root, power) in [
            (main, clear_meta, Power::Read),
            (&descriptor.member_list, drawer, Power::Relay),
        ] {
            let resource = Identifier::from(document_id(doc).map_err(|_| Error::Terms)?);
            let grants = hive.delegations_about(&[resource]).await;
            if !grants[&resource].iter().any(|edge| {
                edge.issuer == resource && edge.audience == root && edge.conveys == Some(power)
            }) || hive.agent_access_on(device, resource).await != Some(power)
            {
                return Err(Error::Standing);
            }
        }
        let rosters = match open.verified_roster_chain().await {
            Ok(chain) => chain,
            Err(DrawerError::NotADescriptor) => return Err(Error::Terms),
            // Not all of it has arrived. A part of the rosters would be a part of the history.
            Err(DrawerError::Absent | DrawerError::Unreadable) => return Err(Error::Standing),
            Err(err) => return Err(Error::Host(Box::new(err.into()))),
        };
        documents.extend(rosters.iter().map(|roster| roster.to_bytes()));
        let rosters: Vec<DocId> = rosters.into_iter().map(crate::hive::doc_id).collect();
        let index = self.drawers.datum_set();
        index
            .replace_roster_docs(reference.drawer, &rosters)
            .await
            .map_err(repository)
            .map_err(Box::new)?;
        let listed = index
            .listed(reference.drawer)
            .await
            .map_err(repository)
            .map_err(Box::new)?;
        for doc in listed {
            // A name in a roster need not be a document's.
            let Ok(document) = document_id(&doc) else {
                continue;
            };
            match hive.agent_access_on(device, document.into()).await {
                // Return the verified read scope even over quota. The runtime
                // compares its cardinality with each agreement before constructing
                // a pull budget, including after restart without any cached scope.
                Some(Power::Relay) => {
                    documents.insert(document.to_bytes());
                }
                // Listed without being shared: nobody can serve it from here.
                None => {}
                Some(_) => return Err(Error::Standing),
            }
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
        expires_at_ms: i64,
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
        verify(&drawer).await?;
        if routes.is_empty() || routes.iter().any(String::is_empty) {
            return Err(Error::Terms);
        }
        let expires_at =
            jiff::Timestamp::from_millisecond(expires_at_ms).map_err(|_| Error::Terms)?;
        let doc = super::discovery::announce_hosted(
            &drawer,
            slot.service.map(DocId::new),
            routes.to_vec(),
            expires_at,
            row.realm,
        )
        .await?;
        if row.phase == Phase::Reserved {
            self.store
                .activate(row, || jiff::Timestamp::now().as_millisecond())
                .await?;
        }
        Ok(Some(doc))
    }
}

/// An effective Read on metadata alone could come from an unrelated direct
/// grant. Check the exact role edge and both local keys as well as the group.
pub(in crate::keyline_drawers) async fn verify(drawer: &OpenDrawer) -> Result<Identifier, Error> {
    let realm = drawer.acting();
    verify_relay(
        drawer,
        Identifier::from_bytes(realm.group.0).unwrap(),
        realm.device.into(),
        Some(realm.steward.into()),
    )
    .await
}

// Both parties must see the same restricted standing. Only the host knows
// which of the proxy's administrators is its local steward.
pub(super) async fn verify_relay(
    drawer: &OpenDrawer,
    proxy: Identifier,
    device: Identifier,
    steward: Option<Identifier>,
) -> Result<Identifier, Error> {
    let hive = drawer.hive();
    let role = |kind| {
        drawer
            .role_node(kind)
            .ok()
            .and_then(|key| Identifier::from_bytes(key.0).ok())
            .ok_or(Error::Standing)
    };
    let relays = role(RoleKind::Relays)?;
    let clear_meta = role(RoleKind::ClearMeta)?;
    let managers = role(RoleKind::ManagerMeta)?;
    let root =
        Identifier::from_bytes(drawer.reference().drawer.node().0).map_err(|_| Error::Standing)?;
    let descriptor =
        Identifier::from(document_id(&drawer.reference().descriptor).map_err(|_| Error::Standing)?);
    let custody =
        Identifier::from(document_id(drawer.manager_meta_doc()).map_err(|_| Error::Standing)?);
    // Without the founding binding we cannot establish that the relay lacks
    // access to the real member-only document, even if the pointer is absent.
    let cipher_meta = drawer.cipher_meta_doc().ok_or(Error::Standing)?;
    let member_list =
        Identifier::from(document_id(drawer.member_list_doc()).map_err(|_| Error::Standing)?);
    let withheld = [
        managers,
        custody,
        role(RoleKind::MemberDocs)?,
        role(RoleKind::CipherMeta)?,
        Identifier::from(document_id(cipher_meta).map_err(|_| Error::Standing)?),
    ];
    let mut principals = vec![proxy, device];
    principals.extend(steward);
    let direct = hive
        .members_of(&[proxy, relays, root, clear_meta], Reach::Direct)
        .await;
    let edge = |resource, subject| {
        direct
            .get(&resource)
            .and_then(|members| members.get(&subject))
            .copied()
    };
    if edge(proxy, device) != Some(Power::Edit)
        || steward.is_some_and(|key| edge(proxy, key) != Some(Power::Admin))
        || edge(relays, proxy) != Some(Power::Read)
        || edge(root, relays) != Some(Power::Relay)
        || edge(root, descriptor) != Some(Power::Relay)
        || edge(clear_meta, relays) != Some(Power::Read)
    {
        return Err(Error::Standing);
    }
    for (resource, expected) in [
        (root, Some(Power::Relay)),
        (member_list, Some(Power::Relay)),
        (descriptor, Some(Power::Read)),
        (clear_meta, Some(Power::Read)),
    ]
    .into_iter()
    .chain(withheld.into_iter().map(|resource| (resource, None)))
    {
        if hive
            .standing(resource, &principals)
            .await
            .into_iter()
            .any(|power| power != expected)
        {
            return Err(Error::Standing);
        }
    }
    Ok(clear_meta)
}
