//! The drawer service on Keyline (ADR 073): creating drawers, the realm's default drawer, the
//! drawers this node's realms stand in, and putting docs into them. It composes [`found_drawer`],
//! [`OpenDrawer`], the [`Listing`] and the [`Realms`].
//!
//! No method names an acting individual. This node acts in each drawer through the realm proxy it
//! holds there (ADR 073 section 7, [`super::realm`]): its steward signs admin acts, its device
//! plain ones. Which realm acts is a function of the drawer, so a drawer this node holds no realm
//! in is [`HostError::NoRealm`]. (Reaching a child drawer through a parent's realm is a later
//! stage.) Exposing the methods over the irpc protocol, with capabilities, is the service wiring
//! that replaces the old handlers.
//!
//! # Realms are the node's memory of drawers
//!
//! A drawer is known here exactly when a realm row exists for it: [`KeylineDrawers::create`] mints
//! the founder's realm, and [`KeylineDrawers::prepare_admission`] mints the realm of a drawer this
//! node is about to be admitted to. The row carries the descriptor, whether the drawer is the
//! realm's default, and the standing bookkeeping. A drawer's standing is read from the graph
//! every time the drawers are listed, for the realm's GROUP (the person is the group, never a
//! key); a drawer the group stood in and no longer does is marked lapsed at that certificate
//! position and stays visible until [`KeylineDrawers::dismiss`], which gives the realm up. A realm
//! minted for an admission that has not arrived (the descriptor is not held yet) is pending: not
//! listed, not lapsed, followed by the listing as soon as the descriptor can be opened.
//!
//! # Default drawer
//!
//! There are no realm ids: the drawer is the realm, and each node has a default drawer for loose
//! docs, the `realmDefault` drawer whose group stands as Owner. It is created on first use. When
//! several exist (two nodes each created one before meeting), the lowest drawer id decides, the
//! same on every node; the choice is a query over the realm rows (default, held, in drawer order)
//! judged by the listing, never a cache.

use std::sync::Arc;

use big_cabinet_core::DocId;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::views::AddDoc;
use big_cabinet_core::drawer::views::AddedDoc;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::drawer::views::EntryState;
use big_cabinet_core::drawer::views::ListedDoc;
use big_cabinet_core::drawer::views::Standing;
use big_hive::Interest;
use big_hive::NewDoc;
use big_hive::Principal;
use big_hive::Subject;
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
use super::listing::Listing;
use super::listing::ListingError;
use super::members::DrawerError;
use super::members::OpenDrawer;
use super::realm::Realm;
use super::realm::RealmEntry;
use super::realm::RealmError;
use super::realm::Realms;
use crate::hive::Founding;
use crate::hive::Hive;
use crate::index::datum_set::DatumSetStore;

#[derive(Debug, thiserror::Error)]
pub enum HostError {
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
    #[error("the hive could not found the doc: {0}")]
    Doc(#[from] big_hive::CreateError),
    #[error("the hive could not found the realm's group: {0:?}")]
    Proxy(big_hive::coordinator::PlanError<std::convert::Infallible, std::convert::Infallible>),
    #[error("{0} is not a doc id")]
    NotADoc(DocId),
    #[error("this node holds no realm in drawer {0:?}")]
    NoRealm(DrawerId),
}

/// What a node does about each realm it comes to hold: the network layer serves the realm's device
/// (a keyhive session endpoint of its own) from the moment it exists.
pub trait RealmObserver: Send + Sync {
    /// A realm of this node exists (founded, prepared for an admission, or held from an earlier run);
    /// its individuals are registered with the hive.
    fn minted<'a>(&'a self, realm: &'a Realm) -> futures::future::BoxFuture<'a, ()>;

    /// The realm was given up; its keys are gone.
    fn forgotten<'a>(&'a self, realm: &'a Realm) -> futures::future::BoxFuture<'a, ()>;
}

/// What an invitee hands its inviter to be admitted: the group of its realm, the card of the realm's
/// device, and the signed keyhive events that establish the group (a proof the inviter takes in
/// before it admits the group, which a keyhive that does not know the group would refuse).
#[derive(Debug, Clone)]
pub struct Admission {
    pub group: GroupKey,
    pub card: keyhive_core::contact_card::ContactCard,
    pub proof: Vec<Vec<u8>>,
}

pub struct KeylineDrawers {
    hive: Arc<Hive>,
    observer: std::sync::OnceLock<Arc<dyn RealmObserver>>,
    listing: Listing,
    /// The stewards of this node's realms, which sign admin acts only ([`crate::hive::DocRealms::is_steward`]).
    stewards: std::sync::RwLock<std::collections::BTreeSet<IndividualId>>,
    /// Each pending admission, with the interest it holds in its descriptor through the realm's
    /// device: the interest is how the hive pulls the descriptor once the inviter admits the group,
    /// and the entry is what [`Self::follow_admitted`] judges again when the hive moves. Dropped
    /// when the drawer is followed ([`Self::judge`]).
    pending:
        std::sync::Mutex<std::collections::BTreeMap<DrawerId, (RealmEntry, Interest<Database>)>>,
    realms: Realms,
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
enum Judged {
    Stands(Standing),
    /// The group held the drawer and does not any longer.
    Lost,
    /// The admission has not arrived: the descriptor is not held, nothing is followed yet.
    Pending,
}

impl KeylineDrawers {
    /// The drawer service over the node's one database (the hive's own), applying its migrations.
    /// The listing records its moves in `index`, the node's datum-set index. `secrets` is the
    /// keyring holding the node `node`'s realm keys, which the hive's embedder serves from the same
    /// [`Realms`] ([`Realms::register_all`] makes the hive hold the realms of an earlier run).
    pub async fn open(
        hive: &Arc<Hive>,
        db: Database,
        index: Arc<DatumSetStore>,
        secrets: Arc<SecretStore>,
        node: &str,
    ) -> Result<Self, HostError> {
        let listing = Listing::open(hive, db.clone(), index).await?;
        let realms = Realms::open(db, secrets, node).await?;
        realms.register_all(hive).await?;
        let this = Self {
            hive: Arc::clone(hive),
            observer: std::sync::OnceLock::new(),
            listing,
            stewards: Default::default(),
            pending: Default::default(),
            realms,
        };
        for entry in this.realms.realm_entries().await? {
            this.stewards
                .write()
                .expect("never held across a panic")
                .insert(entry.realm.steward);
        }
        // admissions prepared before a restart are still awaited
        for entry in this.realms.realm_entries().await? {
            if entry.lapsed_at.is_none() && !this.listing.is_tracked(entry.realm.drawer).await? {
                this.await_admission(&entry).await;
            }
        }
        Ok(this)
    }

    /// Tell `observer` about every realm this node holds now and every one it comes to hold. Once.
    pub async fn observe_realms(&self, observer: Arc<dyn RealmObserver>) -> Result<(), HostError> {
        assert!(
            self.observer.set(Arc::clone(&observer)).is_ok(),
            "the realms are observed once"
        );
        for entry in self.realms.realm_entries().await? {
            observer.minted(&entry.realm).await;
        }
        Ok(())
    }

    async fn minted(&self, realm: &Realm) {
        if let Some(observer) = self.observer.get() {
            observer.minted(realm).await;
        }
    }

    /// The contact card of this node's realm device in `drawer`: what a peer needs to run a keyhive
    /// round with the realm, and the identity a session to it is dialed at.
    pub async fn realm_card(
        &self,
        drawer: DrawerId,
    ) -> Result<keyhive_core::contact_card::ContactCard, HostError> {
        let realm = self.entry(drawer).await?.realm;
        Ok(self.hive.local_keyhive_contact_card(realm.device).await)
    }

    /// Found a drawer through a new realm of this node and remember it. The realm's keys are made
    /// and registered with the hive before the plan that founds the drawer and the realm's group;
    /// a plan that fails gives them up again. The descriptor's first history is staged unsigned
    /// ([`descriptor_doc::stage`]).
    pub async fn create(
        &self,
        accepts: Vec<DocKind>,
        realm_default: bool,
    ) -> Result<DrawerRef, HostError> {
        let reserved = Reserved::new(&self.hive);
        let drawer = reserved.drawer();
        let realm = self
            .realms
            .mint(
                drawer,
                reserved.proxy(),
                &reserved.descriptor(),
                realm_default,
            )
            .await?;
        self.stewards
            .write()
            .expect("never held across a panic")
            .insert(realm.steward);
        let founded = async {
            Realms::register(&self.hive, &realm).await?;
            self.minted(&realm).await;
            Ok::<_, HostError>(
                found_drawer(
                    &self.hive,
                    reserved,
                    &realm,
                    NewDrawer {
                        realm_default,
                        accepts,
                    },
                    descriptor_doc::stage,
                )
                .await?,
            )
        }
        .await;
        let founded = match founded {
            Ok(founded) => founded,
            Err(error) => {
                if let Some(observer) = self.observer.get() {
                    observer.forgotten(&realm).await;
                }
                self.realms.forget(drawer).await?;
                return Err(error);
            }
        };
        let open = OpenDrawer::open(&self.hive, realm, founded.reference.clone()).await?;
        self.listing.track(&open).await?;
        Ok(founded.reference)
    }

    /// Make this node's realm in a drawer it is about to be admitted to, and found its group: the
    /// principal the inviter admits (a member manager's `add_member`, an owner's seat). The
    /// drawer is followed once its descriptor reaches this node ([module docs](self)).
    pub async fn prepare_admission(&self, reference: DrawerRef) -> Result<Admission, HostError> {
        let reservation = self.hive.reserve_group();
        let group = super::found::key(reservation.id());
        let realm = self
            .realms
            .mint(reference.drawer, group, &reference.descriptor, false)
            .await?;
        self.stewards
            .write()
            .expect("never held across a panic")
            .insert(realm.steward);
        let founded = async {
            Realms::register(&self.hive, &realm).await?;
            self.minted(&realm).await;
            found_proxy(&self.hive, reservation, &realm)
                .await
                .map_err(HostError::Proxy)
        }
        .await;
        if let Err(error) = founded {
            if let Some(observer) = self.observer.get() {
                observer.forgotten(&realm).await;
            }
            self.realms.forget(reference.drawer).await?;
            return Err(error);
        }
        let entry = self.entry(reference.drawer).await?;
        self.await_admission(&entry).await;
        // the realm device's card: the inviter takes it to run keyhive rounds with the realm
        let card = self.hive.local_keyhive_contact_card(realm.device).await;
        // what the inviter needs to know G before it admits it: the signed events that establish it
        let proof = self
            .hive
            .keyhive_events_of(
                realm.steward,
                Identifier::from_bytes(group.0).expect("a group is a key"),
            )
            .await;
        Ok(Admission { group, card, proof })
    }

    /// Hold an interest in the descriptor of `entry` through its realm's device until the drawer is
    /// followed.
    async fn await_admission(&self, entry: &RealmEntry) {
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

    /// Follow the drawers whose admission has arrived since it was prepared. Nothing a pending
    /// admission waits for moves the listing (the inviter's delegation, the descriptor reaching
    /// this node, its content, the realm's standing over it), so a drawer nobody lists again would
    /// stay pending for good: the node's driver calls this for every move of the hive
    /// ([`super::follow`]). A drawer it follows moves the listing ([`Listing::track`]), which is
    /// how whoever keeps something per drawer learns of it.
    pub async fn follow_admitted(&self) -> Result<(), HostError> {
        let awaited: Vec<RealmEntry> = self
            .pending
            .lock()
            .expect("never held across a panic")
            .values()
            .map(|(entry, _)| entry.clone())
            .collect();
        for entry in awaited {
            // The graph is asked before the database is read: an invitation the inviter has not
            // honoured costs one ask of the Keyline for each move of the hive, and no query.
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

    async fn entry(&self, drawer: DrawerId) -> Result<RealmEntry, HostError> {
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

    /// How this node's realm stands in `drawer` in the listing now: its group's standing, `None`
    /// when it has none or this node holds no realm there.
    pub async fn standing_in(&self, drawer: DrawerId) -> Result<Option<Standing>, HostError> {
        let Some(realm) = self.realms.get(drawer).await? else {
            return Ok(None);
        };
        let group = Identifier::from_bytes(realm.group.0).expect("a realm's group is a key");
        Ok(self.listing.standing(group, drawer).await?)
    }

    /// The reference of a drawer this node holds a realm in, from its id alone (a placement names
    /// only the id).
    pub async fn reference_of(&self, drawer: DrawerId) -> Result<DrawerRef, HostError> {
        Ok(self.entry(drawer).await?.reference())
    }

    /// Open a drawer through this node's realm in it.
    pub async fn get(&self, reference: DrawerRef) -> Result<OpenDrawer, HostError> {
        let realm = self.entry(reference.drawer).await?.realm;
        Ok(OpenDrawer::open(&self.hive, realm, reference).await?)
    }

    /// How the graph judges the realm's group in its drawer, following the drawer in the listing
    /// when its admission has just arrived.
    async fn judge(&self, entry: &RealmEntry) -> Result<Judged, HostError> {
        let group = Identifier::from_bytes(entry.realm.group.0).expect("a realm's group is a key");
        let drawer = entry.realm.drawer;
        if let Some(standing) = self.listing.standing(group, drawer).await? {
            return Ok(Judged::Stands(standing));
        }
        if entry.lapsed_at.is_some() {
            return Ok(Judged::Lost);
        }
        if self.listing.is_tracked(drawer).await? {
            return Ok(Judged::Lost);
        }
        // Never followed, so the admission may be yet to arrive. Opening the descriptor before it
        // has leaves the realm's view of the doc refused for good, so the graph is asked first:
        // the group has standing over the Drawer node only once it was admitted.
        let node = Identifier::from_bytes(drawer.node().0).expect("a drawer key is a valid key");
        if self.hive.agent_access_on(group, node).await.is_none() {
            return Ok(Judged::Pending);
        }
        let opened = OpenDrawer::open(&self.hive, entry.realm, entry.reference()).await;
        tracing::info!(target: "instr", ?drawer, device = ?entry.realm.device, opened = ?opened.as_ref().map(|_| ()), "INSTR drawer admission judged"); // INSTR
        match opened {
            Ok(open) => {
                self.listing.track(&open).await?;
                // followed from here on: the node's follower holds the descriptor's interest
                // ([`super::follow`], told by the listing's move)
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

    /// The default drawer of this node's realm: the held default drawer whose group owns it, the
    /// lowest drawer id first, created on first use ([module docs](self)).
    pub async fn default_drawer(&self) -> Result<DrawerRef, HostError> {
        self.listing.catch_up().await?;
        for entry in self.realms.default_entries().await? {
            if matches!(self.judge(&entry).await?, Judged::Stands(Standing::Owner)) {
                return Ok(entry.reference());
            }
        }
        self.create(DocKind::everything(), true).await
    }

    /// The drawers this node's realms know: where the group stands now, or lapsed (standing lost,
    /// kept until [`Self::dismiss`]), with what each lists. Delisted entries are left out, and so
    /// are admissions still pending.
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
                    Standing::Lapsed { at }
                }
                (Judged::Lost, Some(at)) => Standing::Lapsed { at },
            };
            let docs = match standing {
                Standing::Lapsed { .. } => Vec::new(),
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
            views.push(DrawerView {
                drawer: entry.reference(),
                standing,
                realm_default: entry.realm_default,
                docs,
            });
        }
        Ok(views)
    }

    /// The drawers this node's realms stand in now, without what they list: [`Self::list_drawers`]
    /// for a caller that keeps something per drawer and reads the docs another way
    /// ([`Listing::subscribe_moves`]).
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

    /// Stop showing a drawer this node's realm lost standing in, and give the realm up. Any
    /// other drawer is left alone.
    pub async fn dismiss(&self, drawer: DrawerId) -> Result<(), HostError> {
        if let Some(entry) = self.realms.realm_entry(drawer).await?
            && entry.lapsed_at.is_some()
        {
            if let Some(observer) = self.observer.get() {
                observer.forgotten(&entry.realm).await;
            }
            self.realms.forget(drawer).await?;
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

    /// Put a doc into a drawer through this node's realm in it ([`AddDoc`]): no doc founds a new
    /// one rooted in the drawer's node (owned); an existing doc is supplied into its Shared role,
    /// founded on first use (shared). A curator's signature lists it at once; a plain member's does
    /// not, until a curator attests it.
    pub async fn add_doc(&self, request: AddDoc) -> Result<AddedDoc, HostError> {
        let entry = self.entry(request.drawer.drawer).await?;
        let realm: Realm = entry.realm;
        // a drawer admitted to is followed in the listing from its first use: the entries read
        // below are the listing's
        self.judge(&entry).await?;
        let open = OpenDrawer::open(&self.hive, realm, request.drawer.clone()).await?;
        let curator = open.is_curator().await?;
        let (document, kind) = match request.doc {
            None => {
                // Rooted in the Drawer node at Edit and nothing else: the realm's device founds it,
                // and keyhive lets a document's history be started by a member of a root audience
                // at Edit (the founder rule), so a device key is never a root of a doc.
                let document = Founding::new()
                    .rooted(vec![(
                        Principal::Id(
                            Identifier::from_bytes(request.drawer.drawer.node().0)
                                .expect("a drawer key is a valid key"),
                        ),
                        Power::Edit,
                    )])
                    .found(&self.hive, realm.device)
                    .await?;
                if curator {
                    open.attest(document).await?;
                }
                (document, EntryKind::Owned)
            }
            Some(existing) => {
                let document = crate::hive::document_id(&existing)
                    .map_err(|_| HostError::NotADoc(existing.clone()))?;
                // the doc's own individual signs the supply (it holds the standing over the doc); a
                // doc of another realm of this node is listed here by this realm's curator attesting it
                let by = crate::hive::senior_reader(&self.hive, &existing)
                    .await
                    .unwrap_or(realm.device);
                open.supply(document, by).await?;
                if curator && by != realm.device {
                    open.attest(document).await?;
                }
                (document, EntryKind::Shared)
            }
        };
        self.listing.catch_up().await?;
        let id = crate::hive::doc_id(document);
        let listed = self
            .listing
            .entries(request.drawer.drawer)
            .await?
            .iter()
            .any(|entry| entry.doc == id && entry.state == EntryState::Listed);
        Ok(AddedDoc {
            doc: id,
            kind,
            listed,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keyline_drawers::test_hive::NODE;
    use crate::keyline_drawers::test_hive::TestNode;
    use crate::keyline_drawers::test_hive::node;
    use big_cabinet_core::drawer::views::MemberLevel;

    async fn service(test: &TestNode) -> KeylineDrawers {
        KeylineDrawers::open(
            &test.hive,
            test.db.clone(),
            crate::keyline_drawers::test_hive::index(&test.db).await,
            Arc::clone(&test.secrets),
            NODE,
        )
        .await
        .unwrap()
    }

    /// A drawer founded by `test.people[founder]`, which this node is not in yet: its reference and
    /// the founder opened on it.
    async fn founded_by_a_person(test: &TestNode, founder: usize) -> (DrawerRef, OpenDrawer) {
        let reserved = Reserved::new(&test.hive);
        let realm = test.people[founder].founder(&reserved);
        let founded = found_drawer(
            &test.hive,
            reserved,
            &realm,
            NewDrawer {
                realm_default: false,
                accepts: DocKind::everything(),
            },
            descriptor_doc::stage,
        )
        .await
        .unwrap();
        let open = OpenDrawer::open(&test.hive, realm, founded.reference.clone())
            .await
            .unwrap();
        (founded.reference, open)
    }

    fn group_id(group: GroupKey) -> Identifier {
        Identifier::from_bytes(group.0).unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_default_drawer_is_created_once_as_the_realm_marked_default_and_found_again() {
        let test = node(1).await;
        let drawers = service(&test).await;
        let first = drawers.default_drawer().await.unwrap();
        assert_eq!(drawers.default_drawer().await.unwrap(), first, "stable");
        let entry = drawers
            .realms
            .realm_entry(first.drawer)
            .await
            .unwrap()
            .unwrap();
        assert!(entry.realm_default, "the realm row says it is the default");
        assert_eq!(entry.reference(), first);
        let views = drawers.list_drawers().await.unwrap();
        assert_eq!(views.len(), 1);
        assert!(views[0].realm_default);
        assert_eq!(views[0].standing, Standing::Owner);
        // a plain drawer is not the default, and gets a realm of its own
        let plain = drawers.create(DocKind::everything(), false).await.unwrap();
        assert_eq!(drawers.default_drawer().await.unwrap(), first);
        assert_ne!(
            drawers.realm(plain.drawer).await.unwrap().group,
            drawers.realm(first.drawer).await.unwrap().group,
            "one realm per drawer"
        );
        assert_eq!(drawers.list_drawers().await.unwrap().len(), 2);
        // a drawer this node holds no realm in is not its to open
        let stranger = DrawerRef {
            drawer: DrawerId::new(GroupKey([5; 32])),
            descriptor: first.descriptor.clone(),
        };
        assert!(matches!(
            drawers.get(stranger).await,
            Err(HostError::NoRealm(_))
        ));
        // a restart over the same database and keyring finds the same default
        let again = service(&test).await;
        assert_eq!(again.default_drawer().await.unwrap(), first);
        drop((drawers, again));
        test.hive.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_drawer_shows_the_standing_it_is_held_at_and_lapses_visibly_until_dismissed() {
        let test = node(1).await;
        let drawers = service(&test).await;
        let (reference, owner) = founded_by_a_person(&test, 0).await;
        let group = drawers
            .prepare_admission(reference.clone())
            .await
            .unwrap()
            .group;
        // admission has not happened: the drawer is pending, neither listed nor lapsed
        assert!(drawers.list_drawers().await.unwrap().is_empty());
        assert!(drawers.held_drawers().await.unwrap().is_empty());

        owner
            .add_member(group_id(group), MemberLevel::Read)
            .await
            .unwrap();
        let view = |views: Vec<DrawerView>| views.into_iter().next().unwrap().standing;
        assert_eq!(
            view(drawers.list_drawers().await.unwrap()),
            Standing::Member {
                level: MemberLevel::Read
            }
        );
        assert_eq!(
            drawers.held_drawers().await.unwrap(),
            vec![reference.clone()]
        );
        // only a lapsed drawer is dismissed
        drawers.dismiss(reference.drawer).await.unwrap();
        assert_eq!(drawers.list_drawers().await.unwrap().len(), 1);

        owner.remove_member(group_id(group)).await.unwrap();
        let lapsed = view(drawers.list_drawers().await.unwrap());
        assert!(matches!(lapsed, Standing::Lapsed { .. }), "{lapsed:?}");
        assert_eq!(
            view(drawers.list_drawers().await.unwrap()),
            lapsed,
            "kept, with its position"
        );
        assert!(drawers.held_drawers().await.unwrap().is_empty());
        drawers.dismiss(reference.drawer).await.unwrap();
        assert!(drawers.list_drawers().await.unwrap().is_empty());
        assert!(
            drawers
                .realms
                .get(reference.drawer)
                .await
                .unwrap()
                .is_none(),
            "the realm was given up"
        );
        drop((owner, drawers));
        test.hive.shutdown().await;
    }

    /// Nothing an admission waits for moves the listing, and nobody lists the drawers here: the
    /// node's driver alone has to notice the inviter's delegation and follow the drawer, and the
    /// drawer it follows has to move the listing though it lists no doc.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_prepared_admission_is_followed_by_the_driver_once_the_group_is_admitted() {
        let test = node(1).await;
        let drawers = Arc::new(service(&test).await);
        let (reference, owner) = founded_by_a_person(&test, 0).await;
        let group = drawers
            .prepare_admission(reference.clone())
            .await
            .unwrap()
            .group;
        let mut moved = drawers.listing().subscribe();
        let mut batches = drawers.listing().subscribe_moves();
        // not admitted: judged again, the drawer stays pending and the listing does not move
        drawers.follow_admitted().await.unwrap();
        assert!(
            !drawers
                .listing()
                .is_tracked(reference.drawer)
                .await
                .unwrap()
        );
        assert!(!moved.has_changed().unwrap());

        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let driver = tokio::spawn(crate::keyline_drawers::follow::follow(
            Arc::clone(&drawers),
            Arc::clone(&test.hive),
            async move {
                stopped.await.expect("the test stops the driver");
            },
        ));
        owner
            .add_member(group_id(group), MemberLevel::Read)
            .await
            .unwrap();
        // the listing's own signal is the only wake: a driver that does not judge the admission
        // leaves this waiting for nextest's kill
        while !drawers
            .listing()
            .is_tracked(reference.drawer)
            .await
            .unwrap()
        {
            moved.changed().await.unwrap();
        }
        assert!(
            batches.recv().await.unwrap().is_empty(),
            "a drawer that lists nothing is announced by a batch that names no doc"
        );
        stop.send(()).unwrap();
        driver.await.unwrap().unwrap();
        drop((owner, drawers));
        test.hive.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn adding_a_doc_is_owned_when_created_in_the_drawer_and_shared_when_it_exists_elsewhere()
    {
        let test = node(1).await;
        let drawers = service(&test).await;
        let hive = &test.hive;

        // as a curator and member: a doc created in the drawer is owned and listed at once
        let (curated, owner) = founded_by_a_person(&test, 0).await;
        let group = drawers
            .prepare_admission(curated.clone())
            .await
            .unwrap()
            .group;
        owner.add_curator(group_id(group)).await.unwrap();
        owner
            .add_member(group_id(group), MemberLevel::Edit)
            .await
            .unwrap();
        let by_curator = drawers
            .add_doc(AddDoc {
                drawer: curated.clone(),
                doc: None,
            })
            .await
            .unwrap();
        assert_eq!(
            (by_curator.kind, by_curator.listed),
            (EntryKind::Owned, true)
        );

        // a doc the node's realm founded elsewhere is supplied into Shared; a curator lists it
        let device = drawers.realm(curated.drawer).await.unwrap().device;
        let elsewhere = hive.create_doc(device, NewDoc::default()).await.unwrap();
        let shared = drawers
            .add_doc(AddDoc {
                drawer: curated.clone(),
                doc: Some(crate::hive::doc_id(elsewhere)),
            })
            .await
            .unwrap();
        assert_eq!((shared.kind, shared.listed), (EntryKind::Shared, true));
        let listed: Vec<_> = drawers
            .list_drawers()
            .await
            .unwrap()
            .remove(0)
            .docs
            .into_iter()
            .map(|doc| (doc.doc, doc.kind))
            .collect();
        assert!(listed.contains(&(by_curator.doc.clone(), EntryKind::Owned)));
        assert!(listed.contains(&(shared.doc.clone(), EntryKind::Shared)));

        // as a plain member: the doc is owned, and is not listed until a curator attests it
        let (plain, owner_of_plain) = founded_by_a_person(&test, 0).await;
        let group = drawers
            .prepare_admission(plain.clone())
            .await
            .unwrap()
            .group;
        owner_of_plain
            .add_member(group_id(group), MemberLevel::Edit)
            .await
            .unwrap();
        let by_member = drawers
            .add_doc(AddDoc {
                drawer: plain.clone(),
                doc: None,
            })
            .await
            .unwrap();
        assert_eq!(
            (by_member.kind, by_member.listed),
            (EntryKind::Owned, false)
        );
        drop((owner, owner_of_plain, drawers));
        test.hive.shutdown().await;
    }
}
