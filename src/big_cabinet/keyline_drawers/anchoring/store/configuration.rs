//! Bootstrap the private configuration drawer, without installing a human realm
//! or serving either of its principals. Only its locator lives in the keyring.
use big_cabinet_core::DocId;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerRef;
use big_hive::Principal;
use big_hive::Reach;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::Error;
use super::Store;
use crate::hive::Founding;
use crate::hive::doc_id;
use crate::hive::document_id;
use crate::keyline_drawers::descriptor_doc;
use crate::keyline_drawers::found::NewDrawer;
use crate::keyline_drawers::found::Reserved;
use crate::keyline_drawers::found::found_drawer;
use crate::keyline_drawers::host::HostError;
use crate::keyline_drawers::host::KeylineDrawers;
use crate::keyline_drawers::members::OpenDrawer;
use crate::keyline_drawers::realm::Realm;
use crate::keyline_drawers::realm::realm_of;

#[derive(serde::Serialize, serde::Deserialize)]
struct Locator {
    reference: DrawerRef,
    group: GroupKey,
    steward: GroupKey,
    device: GroupKey,
    document: DocId,
}

impl Locator {
    async fn found(drawers: &KeylineDrawers) -> Result<Self, HostError> {
        let hive = drawers.hive();
        let keys = drawers.realms();
        let reserved = Reserved::new(hive);
        let realm = Realm {
            drawer: reserved.drawer(),
            group: reserved.proxy(),
            steward: keys.mint_invite_individual(hive, false).await?,
            device: keys.mint_invite_individual(hive, false).await?,
        };
        drawers.register_steward(realm.steward);
        let founded = found_drawer(
            hive,
            reserved,
            &realm,
            NewDrawer {
                realm_default: false,
                accepts: vec![DocKind::Owned],
            },
            descriptor_doc::stage,
        )
        .await?;
        // Same owned root and curator attestation as KeylineDrawers::create_owned,
        // but the private realm never enters the public drawer listing.
        let open = OpenDrawer::open(hive, realm, founded.reference.clone()).await?;
        let drawer =
            Identifier::from_bytes(realm.drawer.node().0).expect("a founded drawer is a key");
        let document = Founding::new()
            .rooted(vec![(Principal::Id(drawer), Power::Edit)])
            .found(hive, realm.device)
            .await?;
        open.attest(document).await?;
        Ok(Self {
            reference: founded.reference,
            group: realm.group,
            steward: GroupKey(realm.steward.to_bytes()),
            device: GroupKey(realm.device.to_bytes()),
            document: doc_id(document),
        })
    }

    const SERVICE: &'static str = "big_cabinet.configuration";

    async fn lookup(drawers: &KeylineDrawers) -> Result<Option<Self>, Error> {
        let realms = drawers.realms();
        let name = blake3::hash(realms.node.as_bytes()).to_hex();
        realms
            .secrets
            .get_secret(Self::SERVICE, &name)
            .await
            .map_err(|err| Error::Identity(err.to_string()))?
            .map(|bytes| {
                serde_json::from_slice(&bytes).map_err(|err| Error::Identity(err.to_string()))
            })
            .transpose()
    }

    async fn load(drawers: &KeylineDrawers) -> Result<Self, Error> {
        if let Some(locator) = Self::lookup(drawers).await? {
            return Ok(locator);
        }
        let realms = drawers.realms();
        let service = Self::SERVICE;
        let name = blake3::hash(realms.node.as_bytes()).to_hex();
        let locator = Self::found(drawers).await.map_err(Box::new)?;
        // No agreement can be written before the pin is durable. An interrupted
        // bootstrap may leave an empty drawer but never an orphaned commitment.
        realms
            .secrets
            .set_secret(service, &name, &serde_json::to_vec(&locator).unwrap())
            .await
            .map_err(|err| Error::Identity(err.to_string()))?;
        Ok(locator)
    }

    async fn open(self, drawers: &KeylineDrawers) -> Result<(DocId, IndividualId), Error> {
        let hive = drawers.hive();
        let realm = realm_of(
            &self.reference.drawer.node().0,
            &self.group.0,
            &self.steward.0,
            &self.device.0,
        );
        // Check the two local key slots on boot. Neither may have been imported
        // as a frozen identity or enabled for serving on the public endpoint.
        for key in [self.device, self.steward] {
            if !super::sqlite::invite_individual(&drawers.realms().db, key.0.to_vec())
                .await?
                .is_some_and(|slot| !slot.frozen && !slot.served)
            {
                return Err(Error::Standing);
            }
        }
        drawers.register_steward(realm.steward);
        let open = OpenDrawer::open(hive, realm, self.reference)
            .await
            .map_err(HostError::from)
            .map_err(Box::new)?;
        let subject = Identifier::from(document_id(&self.document).map_err(|_| Error::Standing)?);
        let drawer = Identifier::from_bytes(realm.drawer.node().0).map_err(|_| Error::Standing)?;
        let grants = hive.delegations_about(&[subject]).await;
        if open.descriptor().realm_default
            || !grants[&subject].iter().any(|edge| {
                edge.issuer == subject
                    && edge.audience == drawer
                    && edge.conveys == Some(Power::Edit)
            })
        {
            return Err(Error::Standing);
        }
        // Do not adopt a shared document or another drawer's realm. The only
        // principals here are the two unserved keys, their proxy and drawer roles.
        let members = hive.members_of(&[subject], Reach::Flattened).await;
        let access = &members[&subject];
        if access.get(&Identifier::from(realm.device)) != Some(&Power::Edit)
            || access.get(&Identifier::from(realm.steward)) != Some(&Power::Edit)
            || access.iter().any(|(key, power)| {
                let node = GroupKey(key.to_bytes());
                *power >= Power::Read
                    && *key != drawer
                    && node != self.group
                    && node != self.steward
                    && node != self.device
                    && !open
                        .descriptor()
                        .roles
                        .iter()
                        .any(|entry| entry.node == node)
            })
        {
            return Err(Error::Standing);
        }
        Ok((self.document, realm.device))
    }
}

impl Store {
    pub(super) async fn has_configuration(&self) -> Result<bool, Error> {
        Ok(self.drawers.anchoring_configuration.initialized()
            || Locator::lookup(&self.drawers).await?.is_some())
    }

    pub(super) async fn private(&self) -> Result<(&DocId, IndividualId), Error> {
        // The first observer may race a writer already holding the writer permit.
        // All handles share the node's independent once-cell for this founding.
        let (doc, device) = self
            .drawers
            .anchoring_configuration
            .get_or_try_init(|| async {
                Locator::load(&self.drawers)
                    .await?
                    .open(&self.drawers)
                    .await
            })
            .await?;
        Ok((doc, *device))
    }
}
