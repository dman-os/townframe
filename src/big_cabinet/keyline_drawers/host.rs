//! The drawer service on Keyline (ADR 073): creating drawers, the realm's default drawer, the
//! drawers an individual stands in, and putting docs into them. It composes [`found_drawer`],
//! [`OpenDrawer`] and the [`Listing`], and owns the two small tables that remember what an
//! individual of this node knows.
//!
//! The methods take the acting individual (`by`) explicitly; the caller resolves it from the doc or
//! capability (`crate::hive::Acting`). Exposing them over the irpc protocol, with capabilities, is
//! the service wiring that replaces the old handlers.
//!
//! # Default drawer
//!
//! There are no realm ids: the drawer is the realm, and each realm has a default drawer for loose
//! docs. Until realm proxy groups exist a realm is an acting individual, so its default drawer is
//! the `realmDefault` drawer that individual owns. It is created on first use. When several exist
//! (two nodes each created one before meeting), the choice is the listing's tie-break: highest
//! standing, then oldest standing, then lowest id. Every default drawer is owned by `by`, so the
//! first two keys are equal here, and the oldest-standing key needs a certificate position the
//! listing does not keep per signer; the lowest id decides. The resolved drawer is cached in
//! `big_cabinet_default_drawers`: a cache, rebuilt from the known drawers whenever the cached one is
//! no longer one `by` owns. The listing, not the table, is the truth.
//!
//! # KeylineDrawers an individual knows
//!
//! `big_cabinet_drawer_known` holds the drawers an individual created or was admitted to. A drawer's
//! standing is read from the graph every time the drawers are listed; a drawer the individual stood
//! in and no longer does is marked lapsed at that certificate position and stays visible until
//! [`KeylineDrawers::dismiss`]. These are per individual, never spanning realms: the node-local drawers
//! that did (present, originated, known, config) are what this replaces.

use std::sync::Arc;

use big_cabinet_core::DocId;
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
use big_hive::NewDoc;
use big_hive::Principal;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use sqlite_rs::Database;

use super::descriptor_doc;
use super::found::FoundError;
use super::found::NewDrawer;
use super::found::found_drawer;
use super::listing::Listing;
use super::listing::ListingError;
use super::listing::sqlite;
use super::members::DrawerError;
use super::members::OpenDrawer;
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
    Found(#[from] FoundError<String>),
    #[error("the hive could not found the doc: {0}")]
    Doc(#[from] big_hive::CreateError),
    #[error("{0} is not a doc id")]
    NotADoc(DocId),
}

pub struct KeylineDrawers {
    hive: Arc<Hive>,
    db: Database,
    listing: Listing,
}

fn bytes(who: IndividualId) -> Vec<u8> {
    Identifier::from(who).to_bytes().to_vec()
}

fn doc_of(stored: &[u8]) -> DocId {
    let bytes: [u8; 32] = stored.try_into().expect("a descriptor id is 32 bytes");
    DocId::new(bytes)
}

fn drawer_bytes(drawer: DrawerId) -> Vec<u8> {
    drawer.node().0.to_vec()
}

impl KeylineDrawers {
    /// The drawer service over the node's one database (the hive's own), applying its migrations. The listing
    /// records its moves in `index`, the node's datum-set index.
    pub async fn open(
        hive: &Arc<Hive>,
        db: Database,
        index: Arc<DatumSetStore>,
    ) -> Result<Self, HostError> {
        let listing = Listing::open(hive, db.clone(), index).await?;
        Ok(Self {
            hive: Arc::clone(hive),
            db,
            listing,
        })
    }

    /// Found a drawer as `by` and remember it. The descriptor's first history is staged unsigned
    /// ([`descriptor_doc::stage`]).
    pub async fn create(
        &self,
        by: IndividualId,
        accepts: Vec<DocKind>,
        realm_default: bool,
    ) -> Result<DrawerRef, HostError> {
        let founded = found_drawer(
            &self.hive,
            by,
            NewDrawer {
                realm_default,
                accepts,
            },
            descriptor_doc::stage,
        )
        .await?;
        self.know(by, founded.reference.clone(), realm_default).await?;
        Ok(founded.reference)
    }

    /// Remember a drawer `by` stands in (one it created, or was admitted to) and follow it in the
    /// listing.
    pub async fn know(
        &self,
        by: IndividualId,
        reference: DrawerRef,
        realm_default: bool,
    ) -> Result<(), HostError> {
        let open = OpenDrawer::open(&self.hive, by, reference.clone()).await?;
        self.listing.track(&open).await?;
        sqlite::remember_drawer(
            &self.db,
            bytes(by),
            drawer_bytes(reference.drawer),
            reference
                .descriptor
                .to_bytes32()
                .expect("a descriptor id is 32 bytes")
                .to_vec(),
            realm_default,
        )
        .await?;
        Ok(())
    }

    /// The listing, for a policy that reads what drawers list.
    pub fn listing(&self) -> &Listing {
        &self.listing
    }

    /// The reference of a drawer `by` knows, from its id alone (a placement names only the id).
    pub async fn reference_of(
        &self,
        by: IndividualId,
        drawer: DrawerId,
    ) -> Result<Option<DrawerRef>, HostError> {
        Ok(sqlite::known_drawers(&self.db, bytes(by))
            .await?
            .into_iter()
            .find(|row| row.drawer == drawer_bytes(drawer))
            .map(|row| DrawerRef {
                drawer,
                descriptor: doc_of(&row.descriptor),
            }))
    }

    /// Open a drawer as `by`.
    pub async fn get(
        &self,
        by: IndividualId,
        reference: DrawerRef,
    ) -> Result<OpenDrawer, HostError> {
        Ok(OpenDrawer::open(&self.hive, by, reference).await?)
    }

    /// The default drawer of `by`'s realm, created on first use ([module docs](self)).
    pub async fn default_drawer(&self, by: IndividualId) -> Result<DrawerRef, HostError> {
        self.listing.catch_up().await?;
        let mut owned = Vec::new();
        for row in sqlite::known_drawers(&self.db, bytes(by)).await? {
            let drawer = DrawerId::new(big_cabinet_core::drawer::GroupKey(
                row.drawer.as_slice().try_into().expect("a stored drawer is 32 bytes"),
            ));
            if row.realm_default
                && row.standing == "held"
                && self.listing.standing(Identifier::from(by), drawer).await? == Some(Standing::Owner)
            {
                owned.push((drawer, row.descriptor));
            }
        }
        // the lowest id decides, every node the same way
        owned.sort_by_key(|(drawer, _)| *drawer);
        let Some((drawer, descriptor)) = owned.into_iter().next() else {
            let reference = self.create(by, DocKind::everything(), true).await?;
            self.cache_default(by, &reference).await?;
            return Ok(reference);
        };
        let reference = DrawerRef {
            drawer,
            descriptor: doc_of(&descriptor),
        };
        self.cache_default(by, &reference).await?;
        Ok(reference)
    }

    async fn cache_default(&self, by: IndividualId, reference: &DrawerRef) -> Result<(), HostError> {
        sqlite::set_default_drawer(
            &self.db,
            bytes(by),
            drawer_bytes(reference.drawer),
            reference
                .descriptor
                .to_bytes32()
                .expect("a descriptor id is 32 bytes")
                .to_vec(),
        )
        .await?;
        Ok(())
    }

    /// The drawers `by` knows: where `by` stands now, or lapsed (standing lost, kept until
    /// [`Self::dismiss`]), with what each lists. Delisted entries are left out.
    pub async fn list_drawers(&self, by: IndividualId) -> Result<Vec<DrawerView>, HostError> {
        self.listing.catch_up().await?;
        let mut views = Vec::new();
        for row in sqlite::known_drawers(&self.db, bytes(by)).await? {
            let drawer = DrawerId::new(big_cabinet_core::drawer::GroupKey(
                row.drawer.as_slice().try_into().expect("a stored drawer is 32 bytes"),
            ));
            let reference = DrawerRef {
                drawer,
                descriptor: doc_of(&row.descriptor),
            };
            let standing = match self.listing.standing(Identifier::from(by), drawer).await? {
                Some(standing) => {
                    if row.standing != "held" {
                        sqlite::set_standing(&self.db, "held".into(), None, bytes(by), row.drawer.clone())
                            .await?;
                    }
                    standing
                }
                None if row.standing == "held" => {
                    let at = self.listing.head().await?;
                    sqlite::set_standing(
                        &self.db,
                        "lapsed".into(),
                        Some(i64::try_from(at).expect("a position fits an integer")),
                        bytes(by),
                        row.drawer.clone(),
                    )
                    .await?;
                    Standing::Lapsed { at }
                }
                None => Standing::Lapsed {
                    at: u64::try_from(row.lapsed_at.expect("a lapsed drawer has its position"))
                        .expect("a stored position is not negative"),
                },
            };
            let docs = match standing {
                Standing::Lapsed { .. } => Vec::new(),
                _ => self
                    .listing
                    .entries(drawer)
                    .await?
                    .into_iter()
                    .filter(|entry| entry.state != EntryState::Delisted)
                    .map(|entry| ListedDoc {
                        doc: entry.doc,
                        kind: entry.kind,
                        state: entry.state,
                    })
                    .collect(),
            };
            views.push(DrawerView {
                drawer: reference,
                standing,
                realm_default: row.realm_default,
                docs,
            });
        }
        Ok(views)
    }

    /// The drawers `by` stands in now, without what they list: [`Self::list_drawers`] for a caller that
    /// keeps something per drawer and reads the docs another way ([`Listing::subscribe_moves`]).
    pub async fn held_drawers(&self, by: IndividualId) -> Result<Vec<DrawerRef>, HostError> {
        self.listing.catch_up().await?;
        let mut held = Vec::new();
        for row in sqlite::known_drawers(&self.db, bytes(by)).await? {
            let drawer = DrawerId::new(big_cabinet_core::drawer::GroupKey(
                row.drawer.as_slice().try_into().expect("a stored drawer is 32 bytes"),
            ));
            if self.listing.standing(Identifier::from(by), drawer).await?.is_some() {
                held.push(DrawerRef {
                    drawer,
                    descriptor: doc_of(&row.descriptor),
                });
            }
        }
        Ok(held)
    }

    /// Stop showing a drawer `by` lost standing in. Any other drawer is left alone.
    pub async fn dismiss(&self, by: IndividualId, drawer: DrawerId) -> Result<(), HostError> {
        sqlite::forget_lapsed(&self.db, bytes(by), drawer_bytes(drawer)).await?;
        Ok(())
    }

    /// Stop showing a lapsed entry of a drawer's listing ([`Listing::dismiss`]).
    pub async fn dismiss_entry(
        &self,
        drawer: DrawerId,
        doc: &DocId,
    ) -> Result<(), HostError> {
        Ok(self.listing.dismiss(drawer, doc).await?)
    }

    /// Put a doc into a drawer as `by` ([`AddDoc`]): no doc founds a new one rooted in the drawer's
    /// node (owned); an existing doc is supplied into its Shared role, founded on first use
    /// (shared). A curator's signature lists it at once; a plain member's does not, until a curator
    /// attests it.
    pub async fn add_doc(
        &self,
        by: IndividualId,
        request: AddDoc,
    ) -> Result<AddedDoc, HostError> {
        let open = OpenDrawer::open(&self.hive, by, request.drawer.clone()).await?;
        let curator = open.is_curator().await?;
        let (document, kind) = match request.doc {
            None => {
                // rooted in the Drawer node at Edit; `by` is a root too, because keyhive lets a
                // document's history be started only by a root audience or an Admin of one
                // A document with no history reads as `Missing` (nothing readable), and the docs
                // service answers every read of it `Pending`, which would fail a node-local service
                // that founds its doc and loads it before its first write. So it is founded with the
                // one change the docs service gives every document: an empty `datums` map.
                use automerge::transaction::Transactable as _;
                let mut seed = automerge::Automerge::new();
                {
                    let mut tx = seed.transaction();
                    tx.put_object(automerge::ROOT, "datums", automerge::ObjType::Map)
                        .expect("a fresh document takes its datums map");
                    tx.commit();
                }
                let document = self
                    .hive
                    .create_doc(
                        by,
                        NewDoc {
                            parents: Vec::new(),
                            roots: Some(vec![
                                (
                                    Principal::Id(
                                        Identifier::from_bytes(request.drawer.drawer.node().0)
                                            .expect("a drawer key is a valid key"),
                                    ),
                                    Power::Edit,
                                ),
                                (Principal::Id(Identifier::from(by)), Power::Admin),
                            ]),
                            content: Some(seed),
                            reservation: None,
                        },
                    )
                    .await?;
                if curator {
                    open.attest(document).await?;
                }
                (document, EntryKind::Owned)
            }
            Some(existing) => {
                let document = crate::hive::document_id(&existing)
                    .map_err(|_| HostError::NotADoc(existing.clone()))?;
                open.supply(document).await?;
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
    use crate::keyline_drawers::test_hive::hive_with_db;
    use big_cabinet_core::drawer::views::MemberLevel;

    #[tokio::test(flavor = "multi_thread")]
    async fn the_default_drawer_is_created_once_per_individual_and_cached() {
        let (hive, db, who) = hive_with_db(&[1, 2]).await;
        let drawers = KeylineDrawers::open(&hive, db.clone(), crate::keyline_drawers::test_hive::index(&db).await)
            .await
            .unwrap();
        let first = drawers.default_drawer(who[0]).await.unwrap();
        assert_eq!(drawers.default_drawer(who[0]).await.unwrap(), first, "stable");
        let cached = sqlite::default_drawer(&db, bytes(who[0])).await.unwrap().unwrap();
        assert_eq!(cached.drawer, drawer_bytes(first.drawer));
        // each realm has its own, and the listing says which is the default
        let other = drawers.default_drawer(who[1]).await.unwrap();
        assert_ne!(other.drawer, first.drawer);
        let views = drawers.list_drawers(who[0]).await.unwrap();
        assert_eq!(views.len(), 1);
        assert!(views[0].realm_default);
        assert_eq!(views[0].standing, Standing::Owner);
        // a plain drawer is not the default
        drawers.create(who[0], DocKind::everything(), false).await.unwrap();
        assert_eq!(drawers.default_drawer(who[0]).await.unwrap(), first);
        assert_eq!(drawers.list_drawers(who[0]).await.unwrap().len(), 2);
        drop(drawers);
        hive.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_drawer_shows_the_standing_it_is_held_at_and_lapses_visibly_until_dismissed() {
        let (hive, db, who) = hive_with_db(&[1, 2]).await;
        let [owner, bob] = [who[0], who[1]];
        let drawers = KeylineDrawers::open(&hive, db.clone(), crate::keyline_drawers::test_hive::index(&db).await)
            .await
            .unwrap();
        let reference = drawers.create(owner, DocKind::everything(), false).await.unwrap();
        let open = drawers.get(owner, reference.clone()).await.unwrap();
        open.add_member(Identifier::from(bob), MemberLevel::Read).await.unwrap();
        drawers.know(bob, reference.clone(), false).await.unwrap();
        let view = |views: Vec<DrawerView>| views.into_iter().next().unwrap().standing;
        assert_eq!(
            view(drawers.list_drawers(bob).await.unwrap()),
            Standing::Member { level: MemberLevel::Read }
        );
        open.remove_member(Identifier::from(bob)).await.unwrap();
        let lapsed = view(drawers.list_drawers(bob).await.unwrap());
        assert!(matches!(lapsed, Standing::Lapsed { .. }), "{lapsed:?}");
        assert_eq!(view(drawers.list_drawers(bob).await.unwrap()), lapsed, "kept, with its position");
        drawers.dismiss(bob, reference.drawer).await.unwrap();
        assert!(drawers.list_drawers(bob).await.unwrap().is_empty());
        // the owner's own view is untouched by dismissals of others
        assert_eq!(view(drawers.list_drawers(owner).await.unwrap()), Standing::Owner);
        drop((open, drawers));
        hive.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn adding_a_doc_is_owned_when_created_in_the_drawer_and_shared_when_it_exists_elsewhere() {
        let (hive, db, who) = hive_with_db(&[1, 2, 3, 4]).await;
        let [owner, alice, bob, dana] = [who[0], who[1], who[2], who[3]];
        let drawers = KeylineDrawers::open(&hive, db.clone(), crate::keyline_drawers::test_hive::index(&db).await)
            .await
            .unwrap();
        let reference = drawers.create(owner, DocKind::everything(), false).await.unwrap();
        let open = drawers.get(owner, reference.clone()).await.unwrap();
        open.add_curator(Identifier::from(alice)).await.unwrap();
        for member in [alice, bob] {
            open.add_member(Identifier::from(member), MemberLevel::Edit).await.unwrap();
            drawers.know(member, reference.clone(), false).await.unwrap();
        }

        // created in the drawer: owned; a curator's doc is listed at once, a plain member's is not
        let by_alice = drawers
            .add_doc(alice, AddDoc { drawer: reference.clone(), doc: None })
            .await
            .unwrap();
        assert_eq!((by_alice.kind, by_alice.listed), (EntryKind::Owned, true));
        let by_bob = drawers
            .add_doc(bob, AddDoc { drawer: reference.clone(), doc: None })
            .await
            .unwrap();
        assert_eq!((by_bob.kind, by_bob.listed), (EntryKind::Owned, false));

        // a doc that exists elsewhere is supplied into Shared; a curator supplying her own lists it
        let alices_own = hive
            .create_doc(alice, NewDoc::default())
            .await
            .unwrap();
        let shared = drawers
            .add_doc(
                alice,
                AddDoc { drawer: reference.clone(), doc: Some(crate::hive::doc_id(alices_own)) },
            )
            .await
            .unwrap();
        assert_eq!((shared.kind, shared.listed), (EntryKind::Shared, true));

        let listed: Vec<_> = drawers
            .list_drawers(owner)
            .await
            .unwrap()
            .remove(0)
            .docs
            .into_iter()
            .map(|doc| (doc.doc, doc.kind))
            .collect();
        assert!(listed.contains(&(by_alice.doc.clone(), EntryKind::Owned)));
        assert!(listed.contains(&(shared.doc.clone(), EntryKind::Shared)));
        assert!(!listed.iter().any(|(doc, _)| *doc == by_bob.doc), "bob's is not listed until a curator attests");
        let _ = dana;
        drop((open, drawers));
        hive.shutdown().await;
    }
}
