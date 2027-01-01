//! The drawer service on Keyline (ADR 073): creating drawers, the realm's default drawer, the
//! drawers this node's realms stand in, putting docs into them, and keyhive-native invites
//! (ADR 077). It composes [`found_drawer`], [`OpenDrawer`], the [`Listing`] and the [`Realms`].

use std::sync::Arc;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::node::RoleKind;
use big_cabinet_core::drawer::views::AddDoc;
use big_cabinet_core::drawer::views::AddedDoc;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::EntryState;
use big_cabinet_core::drawer::views::ListedDoc;
use big_cabinet_core::drawer::views::Permitted;
use big_cabinet_core::drawer::views::Standing;
use big_cabinet_core::text::DESCRIPTION;
use big_cabinet_core::text::TITLE;
use big_cabinet_core::text::TextDatum;
use big_hive::Interest;
use big_hive::MembershipBatch;
use big_hive::Principal;
use big_hive::Subject;
use big_hive::certificates::Annotation;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use secret_utils_rs::SecretStore;
use sqlite_rs::Database;

use super::descriptor_doc;
use super::found::FoundError;
use super::found::NewDrawer;
use super::found::Reserved;
use super::found::found_drawer;
use super::found::found_proxy;
use super::invites::InviteHostError;
use super::invites::InviteNetwork;
use super::listing::Listing;
use super::listing::ListingError;
use super::listing::Verdict;
use super::listing::sqlite;
use super::members::DrawerError;
use super::members::OpenDrawer;
use super::realm::DrawerUse;
use super::realm::Realm;
use super::realm::RealmEntry;
use super::realm::RealmError;
use super::realm::Realms;
use super::signed;
use crate::hive::Founding;
use crate::hive::Hive;
use crate::index::datum_set::DatumSetStore;

mod allocation;
pub(super) use allocation::create_local;
pub(super) mod entries;
#[cfg(test)]
mod tests;

fn plain_text(slot: &str, value: &str) -> (DatumKey, serde_json::Value) {
    (
        DatumKey::from_text(TextDatum::ID, slot).expect("a text key is well formed"),
        serde_json::to_value(TextDatum::plain(value)).expect("a text serializes"),
    )
}

#[derive(Debug, thiserror::Error)]
pub enum HostError {
    #[error(transparent)]
    Commands(#[from] big_cabinet_core::doc::DocsError),
    #[error(transparent)]
    Storage(#[from] sqlite_rs::SqlError),
    #[error(transparent)]
    Listing(#[from] ListingError),
    #[error(transparent)]
    Drawer(#[from] DrawerError),
    #[error(transparent)]
    Realm(#[from] RealmError),
    #[error(transparent)]
    Found(#[from] FoundError<String>),
    #[error(transparent)]
    Entry(#[from] big_cabinet_core::drawer::EntryError),
    #[error(transparent)]
    Invite(#[from] InviteHostError),
    #[error("the hive could not found the doc: {0}")]
    Doc(#[from] big_hive::CreateError),
    #[error("the hive could not found the realm's group: {0:?}")]
    Proxy(big_hive::coordinator::PlanError<std::convert::Infallible, std::convert::Infallible>),
    #[error("{0} is not a doc id")]
    NotADoc(DocId),
    #[error("the drawer does not list {0}")]
    NotListed(DocId),
    #[error("this node holds no realm in drawer {0:?}")]
    NoRealm(DrawerId),
    #[error("drawer {0:?} has no member-only metadata root")]
    NoSensitiveRoot(DrawerId),
}

/// What a node does about each realm and standalone invite individual it comes to hold: the network
/// layer serves each active endpoint individual from the moment it exists.
pub trait RealmObserver: Send + Sync {
    /// A realm of this node exists (founded, prepared for an admission, or held from an earlier run);
    /// its individuals are registered with the hive.
    fn minted<'a>(&'a self, realm: &'a Realm) -> futures::future::BoxFuture<'a, ()>;

    /// The realm was given up; its keys are gone.
    fn forgotten<'a>(&'a self, realm: &'a Realm) -> futures::future::BoxFuture<'a, ()>;

    /// Serve a standalone or unbound individual (`D''`, `D_io`, `U_ind`, `D_ir`, or transient `R`)
    /// on the node's endpoint.
    fn serve_individual<'a>(
        &'a self,
        individual: IndividualId,
    ) -> futures::future::BoxFuture<'a, ()>;

    /// Stop serving a standalone or unbound individual and close any active session held as it.
    fn unserve_individual<'a>(
        &'a self,
        individual: IndividualId,
    ) -> futures::future::BoxFuture<'a, ()>;
}

/// What an invitee hands its inviter to be admitted: the group of its realm, the card of the realm's
/// device, and the signed keyhive events that establish the group.
#[derive(Debug, Clone)]
pub struct Admission {
    pub group: GroupKey,
    pub card: keyhive_core::contact_card::ContactCard,
    pub proof: Vec<Vec<u8>>,
}

impl Admission {
    pub(super) async fn of(hive: &Hive, realm: &Realm) -> Self {
        let group = realm.group;
        let card = hive.local_keyhive_contact_card(realm.device).await;
        let proof = hive
            .keyhive_events_of(
                realm.steward,
                Identifier::from_bytes(group.0).expect("a group is a key"),
            )
            .await;
        Self { group, card, proof }
    }
}

pub struct KeylineDrawers {
    hive: Arc<Hive>,
    pub(super) observer: std::sync::OnceLock<Arc<dyn RealmObserver>>,
    invite_net: Arc<dyn InviteNetwork>,
    commands: crate::doc::commands::Commands,
    listing: Listing,
    /// The stewards of this node's realms, which sign admin acts only ([`crate::hive::DocRealms::is_steward`]).
    stewards: std::sync::RwLock<std::collections::BTreeSet<IndividualId>>,
    /// Each pending admission, with the interest it holds in its descriptor through the realm's
    /// device.
    pending:
        std::sync::Mutex<std::collections::BTreeMap<DrawerId, (RealmEntry, Interest<Database>)>>,
    /// A public reconciliation and the follower must not promote the same proxy concurrently.
    pub(super) binding: tokio::sync::Semaphore,
    /// Wakes the follow driver to reconcile newly-created or changed durable demands.
    pub(super) dialer_wake: Arc<tokio::sync::Notify>,
    /// At most one private document writer per node. Capacity is reserved from
    /// the current signed heads, never from a shared mutable counter.
    pub(super) agreement_writer: tokio::sync::Semaphore,
    pub(super) anchoring_configuration: tokio::sync::OnceCell<(DocId, IndividualId)>,
    pub(super) anchor_demands: super::dialer::Updates,
    /// The same verified, bounded selections used for dialing, never private offers.
    pub(super) collection: super::invites::Collection,
    pub(super) texts: super::titles::Texts,
    /// The readers of invites and tickets being served now, each by one call at a time.
    pub(super) shared_readers: super::shared_reader::SharedReaders,
    /// Serialize lookup and founding, not just the write: concurrent first users
    /// otherwise reserve different identities for the same node-local drawer.
    local_drawer: Arc<tokio::sync::Semaphore>,
    /// Held while this node's own profile is founded, so that it is founded once.
    pub(super) own_profile: tokio::sync::Semaphore,
    realms: Arc<Realms>,
}

impl crate::hive::DocRealms for KeylineDrawers {
    fn is_steward(&self, who: IndividualId) -> bool {
        self.stewards
            .read()
            .expect("never held across a panic")
            .contains(&who)
    }

    fn for_drawer(&self, drawer: DrawerId) -> futures::future::BoxFuture<'_, Option<IndividualId>> {
        Box::pin(async move {
            self.realms
                .get(drawer)
                .await
                .expect("the realm index reads")
                .map(|realm| realm.device)
        })
    }

    fn for_listed<'a>(
        &'a self,
        doc: &'a DocId,
    ) -> futures::future::BoxFuture<'a, Option<IndividualId>> {
        Box::pin(async move {
            let node = Identifier::from_bytes(doc.to_bytes32().ok()?).ok()?;
            for drawer in self
                .listing
                .drawers_listing(doc)
                .await
                .expect("the listing reads")
            {
                if !self
                    .listing
                    .is_listed(drawer, doc)
                    .await
                    .expect("the listing reads")
                {
                    continue;
                }
                let Some(realm) = self
                    .realms
                    .get(drawer)
                    .await
                    .expect("the realm index reads")
                else {
                    continue;
                };
                if self
                    .hive
                    .standing(node, &[Identifier::from(realm.device)])
                    .await[0]
                    >= Some(Power::Edit)
                {
                    return Some(realm.device);
                }
            }
            None
        })
    }

    fn for_placement<'a>(
        &'a self,
        placement: &'a str,
    ) -> futures::future::BoxFuture<'a, Option<IndividualId>> {
        Box::pin(async move {
            let drawer = super::access::placement_drawer(placement)?;
            self.realms
                .get(drawer)
                .await
                .expect("the realm index reads")
                .map(|realm| realm.device)
        })
    }

    fn sign<'a>(
        &'a self,
        who: IndividualId,
        message: &'a [u8],
    ) -> futures::future::BoxFuture<'a, Result<[u8; 64], big_hive::KeyUnavailable>> {
        Box::pin(self.realms.sign(who, message))
    }
}

/// How the graph judges the group of a realm in its drawer.
pub(super) enum Judged {
    Stands(Standing),
    /// The group held the drawer and does not any longer.
    Lost,
    /// The admission has not arrived: the descriptor is not held, nothing is followed yet.
    Pending,
}

impl KeylineDrawers {
    /// The drawer service over the node's one database (the hive's own), applying its migrations.
    pub async fn open(
        hive: &Arc<Hive>,
        db: Database,
        index: Arc<DatumSetStore>,
        secrets: Arc<SecretStore>,
        node: &str,
        invite_net: Arc<dyn InviteNetwork>,
    ) -> Result<Self, HostError> {
        let listing = Listing::open(hive, db.clone(), index).await?;
        let commands = crate::doc::commands::Commands::open(db.clone()).await?;
        let realms = Realms::open(db, secrets, node).await?;
        realms.register_all(hive).await?;
        let this = Self {
            hive: Arc::clone(hive),
            observer: std::sync::OnceLock::new(),
            invite_net,
            commands,
            listing,
            stewards: Default::default(),
            pending: Default::default(),
            texts: Default::default(),
            binding: tokio::sync::Semaphore::new(1),
            dialer_wake: Arc::new(tokio::sync::Notify::new()),
            agreement_writer: tokio::sync::Semaphore::new(1),
            anchoring_configuration: Default::default(),
            collection: Default::default(),
            shared_readers: Default::default(),
            local_drawer: Arc::new(tokio::sync::Semaphore::new(1)),
            own_profile: tokio::sync::Semaphore::new(1),
            anchor_demands: Default::default(),
            realms: Arc::new(realms),
        };
        this.recover_drawers().await?;
        for entry in this.realms.realm_entries().await? {
            this.register_steward(entry.realm.steward);
        }
        for unbound in this.realms.unbound_realms().await? {
            this.register_steward(unbound.steward);
        }
        for entry in this.realms.realm_entries().await? {
            if entry.lapsed_at.is_none() && !this.listing.is_tracked(entry.realm.drawer).await? {
                this.await_admission(&entry).await;
            }
        }
        Ok(this)
    }

    pub(super) fn hive(&self) -> &Arc<Hive> {
        &self.hive
    }

    pub(super) fn realms(&self) -> &Realms {
        &self.realms
    }

    pub fn invite_net(&self) -> &Arc<dyn InviteNetwork> {
        &self.invite_net
    }

    pub(super) fn register_steward(&self, who: IndividualId) {
        self.stewards
            .write()
            .expect("never held across a panic")
            .insert(who);
    }

    /// Tell `observer` about every realm and served invite individual this node holds now and
    /// every one it comes to hold. Once.
    pub async fn observe_realms(&self, observer: Arc<dyn RealmObserver>) -> Result<(), HostError> {
        assert!(
            self.observer.set(Arc::clone(&observer)).is_ok(),
            "the realms are observed once"
        );
        for entry in self.realms.realm_entries().await? {
            observer.minted(&entry.realm).await;
        }
        for unbound in self.realms.unbound_realms().await? {
            observer.serve_individual(unbound.device).await;
        }
        for item in self.realms.invite_individuals().await? {
            if item.served {
                observer.serve_individual(item.individual).await;
            }
        }
        Ok(())
    }

    pub(super) async fn minted(&self, realm: &Realm) {
        if let Some(observer) = self.observer.get() {
            observer.minted(realm).await;
        }
    }

    pub(super) async fn serve_individual(&self, individual: IndividualId) {
        if let Some(observer) = self.observer.get() {
            observer.serve_individual(individual).await;
        }
    }

    pub(super) async fn unserve_individual(&self, individual: IndividualId) {
        if let Some(observer) = self.observer.get() {
            observer.unserve_individual(individual).await;
        }
    }

    /// The contact card of this node's realm device in `drawer`.
    pub async fn realm_card(
        &self,
        drawer: DrawerId,
    ) -> Result<keyhive_core::contact_card::ContactCard, HostError> {
        let realm = self.entry(drawer).await?.realm;
        Ok(self.hive.local_keyhive_contact_card(realm.device).await)
    }

    /// Found an ordinary drawer, or get the node's default (using `accepts` only at founding).
    pub async fn create(
        &self,
        accepts: Vec<DocKind>,
        realm_default: bool,
    ) -> Result<DrawerRef, HostError> {
        if realm_default {
            return create_local(self, accepts, DrawerUse::Default).await;
        }
        self.create_reserved(
            Reserved::new(&self.hive),
            accepts,
            DrawerUse::Ordinary,
            None,
        )
        .await
    }

    async fn create_reserved(
        &self,
        reserved: Reserved,
        accepts: Vec<DocKind>,
        used_as: DrawerUse,
        permit: Option<tokio::sync::OwnedSemaphorePermit>,
    ) -> Result<DrawerRef, HostError> {
        let reserved = reserved.record(&self.realms.db).await?;
        let drawer = reserved.drawer();
        let realms = Arc::clone(&self.realms);
        // Until the realm row exists, another first user cannot see this
        // reservation in default_entries/system_entries. Keep the permit
        // with the mint even if the caller goes away.
        let (reserved, minted, _permit) = super::realm::mint::complete(drawer, async move {
            let minted = realms
                .mint(drawer, reserved.proxy(), &reserved.descriptor(), used_as)
                .await;
            (reserved, minted, permit)
        })
        .await;
        let realm = match minted {
            Ok(realm) => realm,
            Err(error) => {
                // A failed mint may have left seeds before inserting its row.
                if !matches!(error, RealmError::Held) {
                    self.realms.forget(drawer).await?;
                }
                sqlite::finish_local_founding(&self.realms.db, drawer.node().0.to_vec()).await?;
                return Err(error.into());
            }
        };
        let founded = async {
            realm.register(self).await?;
            let initial = match used_as {
                DrawerUse::Ordinary => None,
                DrawerUse::Default => Some((
                    "Main drawer",
                    "Made by this node for documents that were given no other drawer.",
                )),
                DrawerUse::System => Some((
                    "This node",
                    "Cartridges, their settings and grants, and which are installed. Never shared.",
                )),
            };
            // A follow-up edit could be lost after founding, and on restart an
            // absent title is indistinguishable from one the owner removed.
            let seed = if let Some((title, description)) = initial {
                let values = vec![
                    plain_text(TITLE, title),
                    plain_text(DESCRIPTION, description),
                ];
                Some(
                    signed::Seed::sign(&self.hive, realm.device, &reserved.descriptor(), values)
                        .await
                        .map_err(FoundError::Content)?,
                )
            } else {
                None
            };
            Ok::<_, HostError>(
                found_drawer(
                    &self.hive,
                    reserved,
                    &realm,
                    NewDrawer {
                        realm_default: used_as == DrawerUse::Default,
                        accepts,
                    },
                    |descriptor| match seed {
                        Some(seed) => seed.finish(|tx| descriptor_doc::write(tx, descriptor)),
                        None => descriptor_doc::stage(descriptor),
                    },
                )
                .await?,
            )
        }
        .await;
        let founded = match founded {
            Ok(founded) => founded,
            Err(error) => {
                realm.retire(self).await?;
                sqlite::finish_local_founding(&self.realms.db, drawer.node().0.to_vec()).await?;
                return Err(error);
            }
        };
        let open = OpenDrawer::open(&self.hive, realm, founded.reference.clone()).await?;
        self.listing.track(&open).await?;
        sqlite::finish_local_founding(&self.realms.db, drawer.node().0.to_vec()).await?;
        Ok(founded.reference)
    }

    /// Make this node's realm in a drawer it is about to be admitted to, and found its group.
    pub async fn prepare_admission(&self, reference: DrawerRef) -> Result<Admission, HostError> {
        let reservation = self.hive.reserve_group();
        let group = super::found::key(reservation.id());
        let realm = self
            .realms
            .mint(
                reference.drawer,
                group,
                &reference.descriptor,
                DrawerUse::Ordinary,
            )
            .await?;
        let founded = async {
            realm.register(self).await?;
            found_proxy(&self.hive, reservation, &realm)
                .await
                .map_err(HostError::Proxy)
        }
        .await;
        if let Err(error) = founded {
            realm.retire(self).await?;
            return Err(error);
        }
        let entry = self.entry(reference.drawer).await?;
        self.await_admission(&entry).await;
        Ok(Admission::of(&self.hive, &realm).await)
    }

    /// Hold an interest in the descriptor of `entry` through its realm's device until the drawer is
    /// followed.
    pub(super) async fn await_admission(&self, entry: &RealmEntry) {
        let document =
            crate::hive::document_id(&entry.descriptor).expect("a descriptor id is a document id");
        let interest = self
            .hive
            .interest(entry.realm.device, Subject::Document(document))
            .await
            .expect("the hive outlives the drawer service");
        self.pending
            .lock()
            .expect("never held across a panic")
            .insert(entry.realm.drawer, (entry.clone(), interest));
    }

    // Descriptor contents can arrive without a new certificate.
    pub(super) async fn follow_pending(&self) -> Result<(), HostError> {
        let awaited: Vec<RealmEntry> = self
            .pending
            .lock()
            .expect("never held across a panic")
            .values()
            .map(|(entry, _)| entry.clone())
            .collect();
        for entry in awaited {
            let group =
                Identifier::from_bytes(entry.realm.group.0).expect("a realm's group is a key");
            let node = Identifier::from_bytes(entry.realm.drawer.node().0)
                .expect("a drawer key is a valid key");
            if self.hive.agent_access_on(group, node).await.is_some() {
                self.judge(&entry).await?;
            }
        }
        Ok(())
    }

    /// The listing, for a policy that reads what drawers list.
    pub fn listing(&self) -> &Listing {
        &self.listing
    }

    pub(super) async fn entry(&self, drawer: DrawerId) -> Result<RealmEntry, HostError> {
        self.realms
            .realm_entry(drawer)
            .await?
            .ok_or(HostError::NoRealm(drawer))
    }

    /// The realms this node holds, with what it knows of each drawer, in drawer order.
    pub async fn realm_entries(&self) -> Result<Vec<RealmEntry>, HostError> {
        Ok(self.realms.realm_entries().await?)
    }

    /// The drawer whose descriptor names `doc` as a blob inventory, if this node follows it.
    pub async fn inventory_drawer(&self, doc: &DocId) -> Result<Option<DrawerId>, HostError> {
        Ok(self.listing.inventory_drawer(doc).await?)
    }

    /// This node's realm in `drawer`.
    pub async fn realm(&self, drawer: DrawerId) -> Result<Realm, HostError> {
        Ok(self.entry(drawer).await?.realm)
    }

    /// How this node's realm stands in `drawer` in the listing now.
    pub async fn standing_in(&self, drawer: DrawerId) -> Result<Option<Standing>, HostError> {
        let Some(realm) = self.realms.get(drawer).await? else {
            return Ok(None);
        };
        let group = Identifier::from_bytes(realm.group.0).expect("a realm's group is a key");
        Ok(self.listing.standing(group, drawer).await?)
    }

    /// The reference of a drawer this node holds a realm in, from its id alone.
    pub async fn reference_of(&self, drawer: DrawerId) -> Result<DrawerRef, HostError> {
        Ok(self.entry(drawer).await?.reference())
    }

    /// Open a drawer from its id alone, through this node's realm in it and by the descriptor that
    /// realm is bound to.
    pub async fn open_drawer(&self, drawer: DrawerId) -> Result<OpenDrawer, HostError> {
        let entry = self.entry(drawer).await?;
        Ok(OpenDrawer::open(&self.hive, entry.realm, entry.reference()).await?)
    }

    /// Open a drawer as a reference names it, through this node's realm in it. A reference with
    /// another descriptor than the realm's is refused.
    pub async fn get(&self, reference: DrawerRef) -> Result<OpenDrawer, HostError> {
        let entry = self.entry(reference.drawer).await?;
        entry.open(&self.hive, reference).await
    }

    /// How the graph judges the realm's group in its drawer, following the drawer in the listing
    /// when its admission has just arrived.
    pub(super) async fn judge(&self, entry: &RealmEntry) -> Result<Judged, HostError> {
        let group = Identifier::from_bytes(entry.realm.group.0).expect("a realm's group is a key");
        let drawer = entry.realm.drawer;
        if let Some((standing, retired)) =
            self.listing.standing_and_generation(group, drawer).await?
        {
            if retired {
                // The new descriptor and its grants can arrive in either order. Until
                // both arrive a subsequent judgment still sees the retired generation.
                match OpenDrawer::open(&self.hive, entry.realm, entry.reference()).await {
                    Ok(open) => self.listing.ensure_generation(&open).await?,
                    Err(DrawerError::Absent | DrawerError::Unreadable) => {
                        return Ok(Judged::Pending);
                    }
                    Err(error) => return Err(error.into()),
                }
            }
            return Ok(Judged::Stands(standing));
        }
        if entry.lapsed_at.is_some() {
            return Ok(Judged::Lost);
        }
        if self.listing.is_tracked(drawer).await? {
            return Ok(Judged::Lost);
        }
        let node = Identifier::from_bytes(drawer.node().0).expect("a drawer key is a valid key");
        if self.hive.agent_access_on(group, node).await.is_none() {
            return Ok(Judged::Pending);
        }
        let opened = OpenDrawer::open(&self.hive, entry.realm, entry.reference()).await;
        tracing::info!(target: "instr", ?drawer, device = ?entry.realm.device, opened = ?opened.as_ref().map(|_| ()), "INSTR drawer admission judged"); // INSTR
        match opened {
            Ok(open) => {
                self.listing.track(&open).await?;
                self.pending
                    .lock()
                    .expect("never held across a panic")
                    .remove(&drawer);
                Ok(match self.listing.standing(group, drawer).await? {
                    Some(standing) => Judged::Stands(standing),
                    None => Judged::Lost,
                })
            }
            Err(DrawerError::Absent | DrawerError::Unreadable) => Ok(Judged::Pending),
            Err(other) => Err(other.into()),
        }
    }

    /// The default drawer of this node's realm, made the first time it is asked for. It is titled only
    /// then, so a title its owner removed stays removed.
    pub async fn default_drawer(&self) -> Result<DrawerRef, HostError> {
        self.create(DocKind::everything(), true).await
    }

    /// The drawers this node's realms know, without their titles, and with all that the node itself
    /// is permitted there. The node's own passes call this
    /// often, and a title costs opening the descriptor: [`KeylineDrawers::drawer_text`] reads it.
    pub async fn list_drawers(&self) -> Result<Vec<DrawerView>, HostError> {
        self.listing.catch_up().await?;
        let mut views = Vec::new();
        for entry in self.realms.realm_entries().await? {
            let drawer = entry.realm.drawer;
            let standing = match (self.judge(&entry).await?, entry.lapsed_at) {
                (Judged::Pending, _) => continue,
                (Judged::Stands(standing), lapsed_at) => {
                    if lapsed_at.is_some() {
                        self.realms.set_standing(drawer, None).await?;
                    }
                    standing
                }
                (Judged::Lost, None) => {
                    let at = self.listing.head().await?;
                    self.realms.set_standing(drawer, Some(at)).await?;
                    Standing::Lapsed
                }
                (Judged::Lost, Some(_)) => Standing::Lapsed,
            };
            let docs = match standing {
                Standing::Lapsed => Vec::new(),
                _ => self
                    .listing
                    .entries(drawer)
                    .await?
                    .into_iter()
                    .filter(|listed| listed.state != EntryState::Delisted)
                    .map(|listed| ListedDoc {
                        doc: listed.doc,
                        kind: listed.kind,
                        state: listed.state,
                    })
                    .collect(),
            };
            let permitted = match standing {
                Standing::Lapsed => Permitted::default(),
                _ => {
                    let group = Identifier::from_bytes(entry.realm.group.0)
                        .expect("a realm's group is a key");
                    let mut permitted = self.listing.permitted(group, drawer, standing).await?;
                    if entry.system {
                        permitted.grant.clear();
                    }
                    permitted
                }
            };
            views.push(DrawerView {
                drawer,
                title: None,
                standing,
                permitted,
                realm_default: entry.realm_default,
                system: entry.system,
                docs,
            });
        }
        Ok(views)
    }

    /// The drawers this node's realms stand in now, without what they list.
    pub async fn held_drawers(&self) -> Result<Vec<DrawerRef>, HostError> {
        self.listing.catch_up().await?;
        let mut held = Vec::new();
        for entry in self.realms.realm_entries().await? {
            if matches!(self.judge(&entry).await?, Judged::Stands(_)) {
                held.push(entry.reference());
            }
        }
        Ok(held)
    }

    /// Stop showing a drawer this node's realm lost standing in, and give the realm up.
    pub async fn dismiss(&self, drawer: DrawerId) -> Result<(), HostError> {
        if let Some(entry) = self.realms.realm_entry(drawer).await?
            && entry.lapsed_at.is_some()
        {
            entry.realm.retire(self).await?;
            self.listing
                .datum_set()
                .replace_roster_docs(drawer, &[])
                .await
                .map_err(|err| big_cabinet_core::doc::DocsError::Repository(err.to_string()))?;
            self.texts.forget(&entry.descriptor);
            self.pending
                .lock()
                .expect("never held across a panic")
                .remove(&drawer);
        }
        Ok(())
    }

    /// Stop showing a lapsed entry of a drawer's listing ([`Listing::dismiss`]).
    pub async fn dismiss_entry(&self, drawer: DrawerId, doc: &DocId) -> Result<(), HostError> {
        Ok(self.listing.dismiss(drawer, doc).await?)
    }

    async fn for_placement(&self, drawer: DrawerId) -> Result<OpenDrawer, HostError> {
        let entry = self.entry(drawer).await?;
        self.judge(&entry).await?;
        Ok(OpenDrawer::open(&self.hive, entry.realm, entry.reference()).await?)
    }

    /// Internal services create owned documents in their own default drawer. `title` is all that is
    /// in one, and says what it is for wherever the drawer's documents are listed.
    pub(super) async fn create_owned(
        &self,
        drawer: DrawerId,
        title: &str,
    ) -> Result<DocId, HostError> {
        let open = self.for_placement(drawer).await?;
        open.require_curator().await?;
        let root = Identifier::from_bytes(drawer.node().0).expect("a drawer key is a valid key");
        let device = open.acting().device;
        let reservation = self.hive.reserve_doc();
        let doc = crate::hive::doc_id(reservation.id());
        let history = signed::stage(&self.hive, device, &doc, vec![plain_text(TITLE, title)])
            .await
            .map_err(InviteHostError::Failed)?;
        let document = Founding::new()
            .rooted(vec![(Principal::Id(root), Power::Edit)])
            .with_history(history)
            .reserved(&reservation)
            .found(&self.hive, device)
            .await?;
        open.attest(document).await?;
        self.listing.catch_up().await?;
        Ok(doc)
    }

    /// Add an existing document as a curator. Return what the listing actually shows:
    /// supplying an already owned document must not reclassify it as shared.
    pub async fn add_doc(&self, request: AddDoc) -> Result<AddedDoc, HostError> {
        let drawer = request.drawer;
        let version = self.hive.certificate_version().await;
        let open = self.for_placement(drawer).await?;
        open.require_curator().await?;
        self.listing.ensure_generation(&open).await?;
        let (document, verdict) = self.judge_doc(drawer, &request.doc).await?;
        let Some(verdict) = verdict else {
            return Err(HostError::NotListed(request.doc));
        };
        if verdict.listed.is_none() || !verdict.hidden.is_empty() {
            // A lapsed row doesn't say which delistings outlived its supply. Reverse only
            // observed Relay markers; never cut a plaintext route (including legacy Read).
            let mut annotations = Vec::new();
            for hide in verdict.hidden {
                if hide.power != Power::Relay {
                    return Err(HostError::NotListed(request.doc));
                }
                annotations.push(Annotation::Reverse { target: hide.id });
            }
            let mut batch = MembershipBatch::new();
            if verdict.listed.is_none() {
                if verdict.rooted {
                    annotations.push(Annotation::Relay {
                        subject: document.into(),
                        audience: Identifier::from_bytes(drawer.node().0)
                            .expect("valid drawer key"),
                    });
                } else {
                    open.prepare_supply(&mut batch, document, verdict.shared)
                        .await?;
                }
            }
            batch.annotate_at(version, move |_| {
                let decisions = annotations.clone();
                Box::pin(async move { Some(decisions) })
            });
            open.commit(open.acting().device, batch).await?;
        }
        self.listing.catch_up().await?;
        let entry = self
            .listing
            .entry(drawer, &request.doc)
            .await?
            .filter(|entry| entry.state == EntryState::Listed)
            .ok_or_else(|| HostError::NotListed(request.doc.clone()))?;
        Ok(AddedDoc {
            doc: request.doc,
            kind: entry.kind,
        })
    }

    /// Existing Docs shared placements grant access without promising a public listing.
    pub(super) async fn place_shared(&self, request: AddDoc) -> Result<(), HostError> {
        let drawer = request.drawer;
        let open = self.for_placement(drawer).await?;
        let (document, verdict) = self.judge_doc(drawer, &request.doc).await?;
        // Replaying a Docs placement must not create another route. Unlike public
        // Add, this is only an access grant; an editor can sign it too.
        if !verdict.is_some_and(|v| v.rooted || v.shared.is_some()) {
            let mut batch = MembershipBatch::new();
            open.prepare_supply(&mut batch, document, None).await?;
            open.commit(open.acting().device, batch).await?;
        }
        self.listing.catch_up().await?;
        Ok(())
    }

    async fn judge_doc(
        &self,
        drawer: DrawerId,
        doc: &DocId,
    ) -> Result<(DocumentId, Option<Verdict>), HostError> {
        let document =
            crate::hive::document_id(doc).map_err(|_| HostError::NotADoc(doc.clone()))?;
        let verdict = self
            .listing
            .judge(&drawer.node().0, Identifier::from(document))
            .await?;
        Ok((document, verdict))
    }
}

impl Realm {
    async fn register(&self, host: &KeylineDrawers) -> Result<(), RealmError> {
        host.register_steward(self.steward);
        Realms::register(&host.hive, self).await?;
        host.minted(self).await;
        Ok(())
    }

    async fn retire(&self, host: &KeylineDrawers) -> Result<(), RealmError> {
        if let Some(observer) = host.observer.get() {
            observer.forgotten(self).await;
        }
        // Even a failed founding can have registered one or both individuals.
        // Stop using them before erasing the realm's key material: a hive reopened
        // on this database would otherwise try to act as one of them (and a
        // hydrate as an individual with no keys is a refusal, not a read).
        host.hive.unregister_individual(self.steward).await;
        host.hive.unregister_individual(self.device).await;
        host.stewards
            .write()
            .expect("never held across a panic")
            .remove(&self.steward);
        host.realms.forget(self.drawer).await
    }
}

impl RealmEntry {
    // A copied descriptor can name the right drawer but miss a later rotation.
    // Only follow the descriptor bound to this realm at founding or admission.
    async fn open(self, hive: &Arc<Hive>, reference: DrawerRef) -> Result<OpenDrawer, HostError> {
        if self.realm.drawer != reference.drawer || self.descriptor != reference.descriptor {
            return Err(DrawerError::NotADescriptor.into());
        }
        Ok(OpenDrawer::open(hive, self.realm, reference).await?)
    }
}

impl OpenDrawer {
    /// Supplying is already an access grant. Refuse before it, not after checking the listing.
    async fn require_curator(&self) -> Result<(), HostError> {
        if self.is_curator().await? {
            return Ok(());
        }
        Err(DrawerError::Denied {
            needs: big_cabinet_core::drawer::node::RoleKind::Curators,
        }
        .into())
    }

    /// Only the target device signs. Another local reader cannot lend it standing:
    /// a cross-drawer grant must already have reached the device before Add.
    async fn prepare_supply(
        &self,
        batch: &mut MembershipBatch,
        document: DocumentId,
        existing: Option<Power>,
    ) -> Result<(), HostError> {
        let device = self.acting().device;
        let standing = self
            .hive()
            .standing(document.into(), &[device.into()])
            .await[0];
        let Some(power) = standing.filter(|power| power.is_reader()) else {
            return Err(HostError::NotListed(crate::hive::doc_id(document)));
        };
        // Cap the certificate itself, not only what it conveys today. A later
        // promotion of the signer must not turn a Read grant into Edit.
        let level = if power == Power::Read || existing == Some(Power::Read) {
            Power::Read
        } else {
            Power::Edit
        };
        let shared = self.role_node(RoleKind::Shared)?;
        batch.add(
            Identifier::from_bytes(shared.0).expect("valid Shared key"),
            document,
            level,
        );
        Ok(())
    }
}
