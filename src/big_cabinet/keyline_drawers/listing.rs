//! The drawer listing (ADR 073 section 3): which docs a drawer lists, derived from the authority
//! graph by the current standing of each doc's signer, replacing the Automerge roster.
//!
//! # The rule
//!
//! Listing requires both an access route and a signature by someone who **currently stands in
//! Curators** (member managers and owners count through nesting):
//!
//! - **Shared**: a current curator signed the live Read or Edit supply into Shared, and it
//!   conveys at least Read. A separate attestation cannot qualify anyone else's supply.
//! - **Owned**: a live Edit root in the Drawer node and a curator's attestation to that node.
//!   Rooting alone never lists.
//!
//! A current curator's delegation to Delisted **hides** the doc until a current curator reverses
//! that exact occurrence. Neither attesting nor delisting supplies plaintext (ADR 079).
//!
//! When the signer stops standing in Curators or the access route lapses, the entry does not
//! vanish: it becomes **lapsed**, with the last good signer and the certificate position the worker
//! judged it at, so the UI can say why content disappeared, and stays until dismissed
//! ([`Listing::dismiss`]). A curator re-signing, or a survivor signing in their place, lists it again.
//!
//! # The worker
//!
//! [`Listing`] walks the Keyline's certificate sequence ([`BigHive::certificates_after`]) from a
//! durable cursor, one page per [`Listing::step`]. A certificate is a **hint** that something about
//! its subject moved, not a fact to apply: the worker maps it to the (drawer, doc) pairs it may have
//! moved, rejudges those from the point reads ([`BigHive::delegations_about`], [`BigHive::standing`],
//! [`BigHive::supplies_into`]) as the graph stands, and writes the rows and the new cursor in ONE
//! transaction, so a crash at any point resumes without skipping or double-applying (a rejudgement
//! is idempotent). The mapping:
//!
//! - a grant about a doc: every drawer with a delegation of that doc to Drawer, Shared or
//!   Delisted. A grant to a supplier can make an earlier supply count for the first time;
//! - a delegation or revocation whose subject is a drawer's Curators, MemberManagers or Owners node
//!   (a curator joined or left): every doc of the drawer, because standing in Curators decides each
//!   signer;
//! - a revocation about a doc: the drawers that hold a row for it.
//!
//! What a hint cannot name: a curator who loses standing over a shared doc through a group the
//! drawer knows nothing of. [`Listing::resync`] rejudges a whole drawer and is how such a drift is
//! repaired; tracking a drawer runs it too.
//!
//! The worker is driven, not spawned: the service that owns the node runs [`Listing::catch_up`]
//! when the hive's certificates change. A drawer is followed once [`Listing::track`] has read its
//! descriptor; [`Listing::track`] again after a descriptor rewrite (a rotation, a new Shared or
//! Delisted node) refreshes the nodes it follows.
//!
//! Included drawers (Links) are not listed here: an inclusion is signed by the includer riding
//! their own standing in the child, not by a curator of the parent.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use big_cabinet_core::DocId;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::RoleKind;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::drawer::views::EntryState;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Permitted;
use big_cabinet_core::drawer::views::Standing;
use big_cabinet_core::invite::KnownInviteGrantRole;
use big_hive::certificates::Delegated;
use big_hive::certificates::Touched;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use sqlite_rs::Database;

use super::members::OpenDrawer;
use crate::hive::Hive;
use crate::index::datum_set::DatumSetStore;

pub mod sqlite {
    include!("listing/sqlite/gen.rs");
}

/// Certificates read per [`Listing::step`].
const PAGE: usize = 256;

/// Commits a slow consumer of [`Listing::subscribe_moves`] may fall behind by before it is told to read
/// everything again.
const MOVES_BACKLOG: usize = 256;

const DRAWER: &str = "drawer";
const SHARED: &str = "shared";
const DELISTED: &str = "delisted";
const CURATORS: &str = "curators";
const MANAGERS: &str = "managers";
const OWNERS: &str = "owners";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub doc: DocId,
    pub kind: EntryKind,
    pub state: EntryState,
    /// The signer that listed it, or the last good one for a lapsed entry.
    pub signer: Identifier,
}

impl Entry {
    fn decode(doc: DocId, kind: &str, state: &str, lapsed_at: Option<i64>, signer: &[u8]) -> Self {
        Self {
            doc,
            kind: match kind {
                "owned" => EntryKind::Owned,
                "shared" => EntryKind::Shared,
                other => unreachable!("the worker writes only owned or shared, not {other}"),
            },
            state: match (state, lapsed_at) {
                ("listed", _) => EntryState::Listed,
                ("delisted", _) => EntryState::Delisted,
                ("lapsed", Some(0..)) => EntryState::Lapsed,
                other => unreachable!("the worker writes only these states, not {other:?}"),
            },
            signer: identifier(signer),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ListingError {
    #[error("the listing's storage failed: {0}")]
    Storage(#[from] sqlite_rs::SqlError),
    #[error("the index could not record the listing's move: {0}")]
    Index(String),
}

/// What the graph says of one doc in one drawer right now: the access route the drawer has to it,
/// the signer that lists it, and each outstanding delisting. An Add needs the exact targets
/// even when a route lapsed and the projected row no longer says Delisted.
pub(super) struct Verdict {
    drawer: Vec<u8>,
    doc: Identifier,
    pub(super) rooted: bool,
    /// Strongest live supply, even from a non-curator. It limits how much a new
    /// supply may grant, but is not itself evidence of a listing.
    pub(super) shared: Option<Power>,
    pub(super) listed: Option<(EntryKind, Identifier)>,
    pub(super) hidden: Vec<Delegated>,
}

mod decisions;

pub struct Listing {
    hive: Arc<Hive>,
    db: Database,
    /// Told in the transaction that writes an entry, so a poll that follows the drawer sees the
    /// doc join or leave as a fact of the frontier ([`DatumSetStore::listing_moved`]).
    index: Arc<DatumSetStore>,
    /// Advances whenever the worker writes or removes a row, so a consumer of [`Self::entries`]
    /// learns that what a drawer lists may have changed.
    changes: tokio::sync::watch::Sender<u64>,
    /// The docs each commit wrote or removed a row for, so a consumer that keeps something per doc
    /// reads those and not every drawer ([`Self::subscribe_moves`]).
    moves: tokio::sync::broadcast::Sender<Arc<[DocId]>>,
}

fn bytes(id: Identifier) -> Vec<u8> {
    id.to_bytes().to_vec()
}

fn identifier(bytes: &[u8]) -> Identifier {
    Identifier::from_bytes(bytes.try_into().expect("a stored key is 32 bytes"))
        .expect("a stored key was a valid key")
}

fn node(key: GroupKey) -> Identifier {
    Identifier::from_bytes(key.0).expect("a descriptor names keys of nodes it found")
}

/// The position the walk of the certificates has reached.
async fn cursor(db: &impl sqlite_rs::QueryExecutor) -> Result<u64, ListingError> {
    Ok(u64::try_from(sqlite::position(db).await?.unwrap_or(0))
        .expect("a stored cursor is not negative"))
}

fn doc_id(doc: Identifier) -> DocId {
    crate::hive::doc_id(DocumentId::from(doc))
}

impl Listing {
    /// The projection whose frontier includes this listing's membership changes.
    pub fn datum_set(&self) -> &Arc<DatumSetStore> {
        &self.index
    }

    /// A listing over `db`, the node's one database (the hive's own), applying its migrations.
    pub async fn open(
        hive: &Arc<Hive>,
        db: Database,
        index: Arc<DatumSetStore>,
    ) -> Result<Self, ListingError> {
        db.apply_migrations(sqlite::MIGRATION_TABLE, sqlite::MIGRATIONS)
            .await?;
        Ok(Self {
            hive: Arc::clone(hive),
            db,
            index,
            changes: tokio::sync::watch::channel(0).0,
            moves: tokio::sync::broadcast::channel(MOVES_BACKLOG).0,
        })
    }

    /// A signal that advances whenever a row of any drawer's listing is written or removed, or a
    /// drawer starts being followed ([`Self::track`]). The
    /// worker is driven, not spawned ([module docs](self)), so it advances when whoever drives
    /// [`Self::catch_up`] (every `KeylineDrawers` call that reads the listing, a consumer that
    /// wakes on this) finds certificates it has not judged. It is a hint to re-read
    /// [`Self::entries`], never a record of what changed.
    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<u64> {
        self.changes.subscribe()
    }

    /// The docs of each commit that wrote or removed a row of a drawer's listing, and a batch that
    /// names none when a drawer starts being followed ([`Self::track`]). A receiver that lags
    /// is told so and reads the listing whole: the docs it missed are not named again.
    pub fn subscribe_moves(&self) -> tokio::sync::broadcast::Receiver<Arc<[DocId]>> {
        self.moves.subscribe()
    }

    /// The drawers that list `doc` (not delisted) now.
    pub async fn drawers_listing(&self, doc: &DocId) -> Result<Vec<DrawerId>, ListingError> {
        Ok(
            sqlite::visible_drawers_with_doc(&self.db, doc.as_bytes().to_vec())
                .await?
                .into_iter()
                .map(|drawer| {
                    DrawerId::new(GroupKey(
                        drawer
                            .as_slice()
                            .try_into()
                            .expect("a stored drawer is 32 bytes"),
                    ))
                })
                .collect(),
        )
    }

    /// A point lookup: adding a doc must not enumerate the drawer before and after each supply.
    pub(super) async fn entry(
        &self,
        drawer: DrawerId,
        doc: &DocId,
    ) -> Result<Option<Entry>, ListingError> {
        Ok(sqlite::entry(
            &self.db,
            bytes(node(drawer.node())),
            doc.as_bytes().to_vec(),
        )
        .await?
        .map(|row| {
            Entry::decode(
                doc.clone(),
                &row.kind,
                &row.state,
                row.lapsed_at,
                &row.signer,
            )
        }))
    }

    /// Whether this drawer currently lists the document, excluding historical lapsed rows.
    pub(super) async fn is_listed(
        &self,
        drawer: DrawerId,
        doc: &DocId,
    ) -> Result<bool, ListingError> {
        Ok(sqlite::entry(
            &self.db,
            bytes(node(drawer.node())),
            doc.as_bytes().to_vec(),
        )
        .await?
        .is_some_and(|entry| entry.state == "listed"))
    }

    /// The drawer whose descriptor names `doc` as one of its blob inventories (one indexed lookup).
    pub async fn inventory_drawer(&self, doc: &DocId) -> Result<Option<DrawerId>, ListingError> {
        Ok(sqlite::inventory_drawer(&self.db, doc.as_bytes().to_vec())
            .await?
            .map(|drawer| {
                DrawerId::new(GroupKey(
                    drawer
                        .as_slice()
                        .try_into()
                        .expect("a stored drawer is 32 bytes"),
                ))
            }))
    }

    /// Follow the drawer `open` names: record the nodes of its descriptor whose certificates move
    /// its rows, and judge the whole drawer by them. Calling it again after a descriptor rewrite
    /// replaces the nodes followed.
    ///
    /// The nodes and the rows are written in one transaction. A drawer that is followed counts as
    /// judged up to the cursor, and nothing looks at it again until a certificate moves it: written
    /// apart, every reader in between would take the drawer for an empty one, and a crash there
    /// would leave it empty.
    pub async fn track(&self, open: &OpenDrawer) -> Result<(), ListingError> {
        let reference = open.reference();
        let drawer = bytes(node(reference.drawer.node()));
        let descriptor = open.descriptor();
        let followed: BTreeMap<String, Identifier> = [
            (DRAWER, Some(reference.drawer.node())),
            (SHARED, descriptor.role(&RoleKind::Shared)),
            (DELISTED, descriptor.role(&RoleKind::Delisted)),
            (CURATORS, descriptor.role(&RoleKind::Curators)),
            (MANAGERS, descriptor.role(&RoleKind::MemberManagers)),
            (OWNERS, descriptor.role(&RoleKind::Owners)),
        ]
        .into_iter()
        .filter_map(|(role, key)| Some((role.to_owned(), node(key?))))
        .collect();
        let moved = loop {
            let at = self.head().await?;
            let verdicts = self.judge_drawer_by(&drawer, &followed).await?;
            let mut tx = self.db.begin_write().await?;
            // The walk went past what these verdicts saw, and passed this drawer over.
            if cursor(&tx).await? > at {
                continue;
            }
            sqlite::track_drawer(
                &tx,
                drawer.clone(),
                reference
                    .descriptor
                    .to_bytes32()
                    .expect("a descriptor id is 32 bytes")
                    .to_vec(),
            )
            .await?;
            sqlite::clear_nodes(&tx, drawer.clone()).await?;
            sqlite::clear_inventories(&tx, drawer.clone()).await?;
            for inventory in &descriptor.inventories {
                sqlite::put_inventory(&tx, inventory.doc.as_bytes().to_vec(), drawer.clone())
                    .await?;
            }
            for (role, key) in &followed {
                sqlite::put_node(&tx, bytes(*key), drawer.clone(), role.clone()).await?;
            }
            sqlite::bump_follow_generation(&tx).await?;
            let moved = self.write(&mut tx, verdicts, at).await?;
            tx.commit().await?;
            break moved;
        };
        self.announce(moved);
        // A drawer that starts being followed moves which drawers the node holds even when it lists
        // nothing yet, and no row is written for that: whoever keeps something per drawer reads the
        // drawers again, on the signal and on a batch that names no doc.
        self.changes.send_modify(|changes| *changes += 1);
        drop(self.moves.send(Arc::from([])));
        Ok(())
    }

    /// A peer may have learned of a rotation since it first tracked this drawer.
    pub(super) async fn ensure_generation(&self, open: &OpenDrawer) -> Result<(), ListingError> {
        let nodes = self.nodes(&open.reference().drawer.node().0).await?;
        if nodes.get(CURATORS).copied() != open.descriptor().role(&RoleKind::Curators).map(node) {
            self.track(open).await?;
        }
        Ok(())
    }

    /// Rejudge every doc a drawer may list or has listed, as the graph stands now.
    pub async fn resync(&self, drawer: DrawerId) -> Result<(), ListingError> {
        let key = bytes(node(drawer.node()));
        // If a page from beyond our snapshot beat us to publication, re-read
        // this drawer: resync also covers rows no certificate in that page named.
        loop {
            let follows = self.follows().await?;
            let at = self.head().await?;
            let verdicts = self.judge_drawer(&key).await?;
            if self.commit(verdicts, follows, at, None).await? {
                return Ok(());
            }
        }
    }

    /// Walk one page of certificates. `true` if more remain past the cursor it committed.
    pub async fn step(&self) -> Result<bool, ListingError> {
        let follows = self.follows().await?;
        let cursor = cursor(&self.db).await?;
        let page = self.hive.certificates_after(cursor, PAGE).await;
        let through = page.through(PAGE);
        if through == cursor {
            return Ok(false);
        }
        let mut changed = BTreeSet::new();
        let mut whole = BTreeSet::new();
        let mut partial = BTreeMap::<Vec<u8>, BTreeMap<Identifier, Vec<Delegated>>>::new();
        for entry in &page.entries {
            let subject = match entry.touched {
                Touched::Delegation { subject, .. } => subject,
                Touched::Revocation {
                    subject: Some(subject),
                    ..
                } => {
                    for drawer in sqlite::drawers_with_doc(&self.db, bytes(subject)).await? {
                        partial
                            .entry(drawer)
                            .or_default()
                            .entry(subject)
                            .or_default();
                    }
                    subject
                }
                Touched::Revocation { subject: None, .. } => continue,
            };
            changed.insert(subject);
        }
        // A key signs with the standing of the groups it is in, so a group whose members changed
        // moves what stands above it as well: the drawers it curates, and the documents its members
        // may supply. A replica can also learn who is in a group after the signatures they made. The
        // climb ends at a followed drawer's own nodes.
        let mut climb = Vec::from_iter(changed.iter().copied());
        while let Some(subject) = climb.pop() {
            let followed = sqlite::node_of(&self.db, bytes(subject)).await?;
            if followed.is_empty() {
                for edge in self.hive.supplies_into(subject).await {
                    if changed.insert(edge.subject) {
                        climb.push(edge.subject);
                    }
                }
            }
            for row in followed {
                if matches!(row.role.as_str(), CURATORS | MANAGERS | OWNERS) {
                    whole.insert(row.drawer);
                }
            }
        }
        // A supply seen before its issuer's grant may have no projection row. Look
        // up all of the touched subjects' audiences once, not just the new edge's.
        let mut by_audience = BTreeMap::<Identifier, Vec<Delegated>>::new();
        for edge in self
            .hive
            .delegations_about(&Vec::from_iter(changed))
            .await
            .into_values()
            .flatten()
        {
            by_audience.entry(edge.audience).or_default().push(edge);
        }
        for (audience, edges) in by_audience {
            for row in sqlite::node_of(&self.db, bytes(audience)).await? {
                if matches!(row.role.as_str(), DRAWER | SHARED | DELISTED) {
                    let docs = partial.entry(row.drawer).or_default();
                    for edge in &edges {
                        docs.entry(edge.subject).or_default().push(*edge);
                    }
                }
            }
        }
        let mut verdicts = Vec::new();
        for drawer in whole {
            partial.remove(&drawer);
            verdicts.extend(self.judge_drawer(&drawer).await?);
        }
        for (drawer, docs) in partial {
            verdicts.extend(self.judge_docs(&drawer, docs).await?);
        }
        let committed = self
            .commit(verdicts, follows, through, Some(cursor))
            .await?;
        Ok(!committed || through < page.head)
    }

    /// Walk until the cursor reaches the head of the certificate sequence.
    pub async fn catch_up(&self) -> Result<(), ListingError> {
        while self.step().await? {}
        Ok(())
    }

    /// What `drawer` lists, with its hidden and lapsed entries, by doc.
    pub async fn entries(&self, drawer: DrawerId) -> Result<Vec<Entry>, ListingError> {
        Ok(sqlite::entries(&self.db, bytes(node(drawer.node())))
            .await?
            .into_iter()
            .map(|row| {
                Entry::decode(
                    doc_id(identifier(&row.doc)),
                    &row.kind,
                    &row.state,
                    row.lapsed_at,
                    &row.signer,
                )
            })
            .collect())
    }

    /// Where the certificate sequence stands, as the listing reads it now.
    pub(super) async fn head(&self) -> Result<u64, ListingError> {
        let cursor = cursor(&self.db).await?;
        Ok(self.hive.certificates_after(cursor, 1).await.head)
    }

    /// How `who` stands in a followed drawer now: an owner if they hold Admin over its Owners
    /// role, else a member at the level they hold over the Drawer node, else `None`.
    pub async fn standing(
        &self,
        who: Identifier,
        drawer: DrawerId,
    ) -> Result<Option<Standing>, ListingError> {
        Ok(self
            .standing_and_generation(who, drawer)
            .await?
            .map(|(standing, _)| standing))
    }

    /// Also report if the tracked Curators have lost their fixed supply to the
    /// drawer. A remote rotation retires that generation without rewriting its seats.
    pub(super) async fn standing_and_generation(
        &self,
        who: Identifier,
        drawer: DrawerId,
    ) -> Result<Option<(Standing, bool)>, ListingError> {
        let nodes = self.nodes(&drawer.node().0).await?;
        let (Some(&drawer_node), Some(&curators)) = (nodes.get(DRAWER), nodes.get(CURATORS)) else {
            return Ok(None);
        };
        let powers = self.hive.standing(drawer_node, &[who, curators]).await;
        let standing = if let Some(owners) = nodes.get(OWNERS)
            && self.hive.standing(*owners, &[who]).await[0] == Some(Power::Admin)
        {
            Standing::Owner
        } else {
            match powers[0] {
                Some(Power::Read) => Standing::Member {
                    level: MemberLevel::Read,
                },
                Some(Power::Edit | Power::Admin) => Standing::Member {
                    level: MemberLevel::Edit,
                },
                Some(Power::Relay) => Standing::Relay,
                None => return Ok(None),
            }
        };
        Ok(Some((standing, powers[1] < Some(Power::Edit))))
    }

    /// What `who` may do in a followed drawer. The Curators node answers for the managers too: they
    /// and the owners above them are the only ones who hold Admin over it.
    pub(super) async fn permitted(
        &self,
        who: Identifier,
        drawer: DrawerId,
        standing: Standing,
    ) -> Result<Permitted, ListingError> {
        use KnownInviteGrantRole as Role;
        const CONTENT: [Role; 3] = [Role::MemberRead, Role::MemberEdit, Role::Curator];
        let nodes = self.nodes(&bytes(node(drawer.node()))).await?;
        let seat = match nodes.get(CURATORS) {
            Some(curators) => self.hive.standing(*curators, &[who]).await[0],
            None => None,
        };
        let (grant, remove) = match (standing, seat) {
            (Standing::Owner, _) => (Role::ALL.to_vec(), Role::ALL.to_vec()),
            // A manager can add another, but removing one replaces the drawer's roles, which only
            // an owner can do.
            (_, Some(Power::Admin)) => (
                CONTENT.into_iter().chain([Role::MemberManager]).collect(),
                CONTENT.to_vec(),
            ),
            _ => Default::default(),
        };
        Ok(Permitted {
            edit: matches!(
                standing,
                Standing::Owner
                    | Standing::Member {
                        level: MemberLevel::Edit
                    }
            ),
            publish: seat.is_some_and(Power::is_editor),
            grant,
            remove,
        })
    }

    /// Drop a lapsed entry the user has seen. Another state is left alone.
    pub async fn dismiss(&self, drawer: DrawerId, doc: &DocId) -> Result<(), ListingError> {
        let doc = Identifier::from_bytes(doc.to_bytes32().expect("a doc id is 32 bytes"))
            .expect("a doc id is a valid key");
        sqlite::dismiss_lapsed(&self.db, bytes(node(drawer.node())), bytes(doc)).await?;
        self.changes.send_modify(|changes| *changes += 1);
        Ok(())
    }

    /// Whether the drawer is followed ([`Self::track`]): a followed drawer has nodes.
    pub async fn is_tracked(&self, drawer: DrawerId) -> Result<bool, ListingError> {
        Ok(!self.nodes(&bytes(node(drawer.node()))).await?.is_empty())
    }

    /// The followed nodes of a drawer, by role.
    async fn nodes(&self, drawer: &[u8]) -> Result<BTreeMap<String, Identifier>, ListingError> {
        Ok(sqlite::nodes_of(&self.db, drawer.to_vec())
            .await?
            .into_iter()
            .map(|row| (row.role, identifier(&row.node)))
            .collect())
    }

    /// How often the followed nodes were replaced. It is read before anything that depends on which
    /// nodes are followed, and [`Self::commit`] refuses if it moved since.
    async fn follows(&self) -> Result<i64, ListingError> {
        Ok(sqlite::follow_generation(&self.db).await?)
    }

    /// Write the verdicts' rows and, if `start` is given, move the cursor from it, in one
    /// transaction. `false` if the verdicts are out of date, and nothing was written.
    async fn commit(
        &self,
        verdicts: Vec<Verdict>,
        follows: i64,
        at: u64,
        start: Option<u64>,
    ) -> Result<bool, ListingError> {
        let mut tx = self.db.begin_write().await?;
        // Several readers drive catch_up. If another reader already published this
        // page, an older observation must not overwrite its rows or rewind the walk.
        let position = cursor(&tx).await?;
        if position > at || start.is_some_and(|start| position != start) {
            return Ok(false);
        }
        // Following another drawer, or the successor of a rotated one, changes whose signatures
        // count and which drawers a page moves, without advancing the certificate cursor.
        if sqlite::follow_generation(&tx).await? != follows {
            return Ok(false);
        }
        let moved = self.write(&mut tx, verdicts, at).await?;
        if start.is_some() {
            sqlite::set_position(&tx, i64::try_from(at).expect("a cursor fits an integer")).await?;
        }
        tx.commit().await?;
        self.announce(moved);
        Ok(true)
    }

    /// Write the rows of `verdicts` and tell the index of them, and give back the docs moved.
    /// A doc with no curator's signature that was listed before lapses at `at`; one never listed
    /// leaves no row.
    async fn write(
        &self,
        tx: &mut sqlite_rs::Tx,
        verdicts: Vec<Verdict>,
        at: u64,
    ) -> Result<Vec<DocId>, ListingError> {
        let mut moved = Vec::new();
        for verdict in verdicts {
            let doc_id = doc_id(verdict.doc);
            let (drawer, doc) = (verdict.drawer, bytes(verdict.doc));
            let before = sqlite::entry(&*tx, drawer.clone(), doc.clone()).await?;
            let (kind, state, signer, lapsed_at) = match (verdict.listed, before) {
                (Some((kind, signer)), _) => (
                    kind,
                    if verdict.hidden.is_empty() {
                        "listed"
                    } else {
                        "delisted"
                    },
                    bytes(signer),
                    None,
                ),
                (None, Some(before)) if before.state == "lapsed" => continue,
                (None, Some(before)) => (
                    match before.kind.as_str() {
                        "owned" => EntryKind::Owned,
                        _ => EntryKind::Shared,
                    },
                    "lapsed",
                    before.signer,
                    Some(i64::try_from(at).expect("a position fits an integer")),
                ),
                (None, None) => continue,
            };
            let kind = match kind {
                EntryKind::Owned => "owned",
                EntryKind::Shared => "shared",
            };
            sqlite::put_entry(
                &*tx,
                drawer,
                doc,
                doc_id.to_string(),
                kind.to_owned(),
                state.to_owned(),
                signer,
                lapsed_at,
            )
            .await?;
            moved.push(doc_id);
        }
        if !moved.is_empty() {
            self.index
                .listing_moved(tx, moved.iter().cloned())
                .await
                .map_err(|error| ListingError::Index(format!("{error:#}")))?;
        }
        Ok(moved)
    }

    /// Tell the followers of what a committed transaction wrote.
    fn announce(&self, moved: Vec<DocId>) {
        if moved.is_empty() {
            return;
        }
        self.index.listing_committed();
        self.changes.send_modify(|changes| *changes += 1);
        // Whoever follows the moves is not owed one: with no receiver there is nobody to tell.
        drop(self.moves.send(moved.into()));
    }
}

#[cfg(test)]
mod inclusion;

#[cfg(test)]
#[path = "listing_tests.rs"]
mod tests;
