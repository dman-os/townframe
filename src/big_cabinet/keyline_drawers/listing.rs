//! The drawer listing (ADR 073 section 3): which docs a drawer lists, derived from the authority
//! graph by the current standing of each doc's signer, replacing the Automerge roster.
//!
//! # The rule
//!
//! Listing requires both an access route and a signature by someone who **currently stands in
//! Curators** (member managers and owners count through nesting):
//!
//! - **Shared**: a live supply into Shared conveying at least Read. A current curator signs either
//!   that supply or a separate attestation to the Drawer node.
//! - **Owned**: a live Edit root in the Drawer node and a curator's attestation to that node.
//!   Rooting alone never lists.
//!
//! A current curator's delegation to Delisted **hides** the doc ([`EntryState::Delisted`]). Neither
//! attesting nor delisting supplies plaintext: these signals name Relay, not Read (ADR 078).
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
//! - a delegation whose audience is a drawer's Drawer, Shared or Delisted node: that doc, in that
//!   drawer;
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
use big_cabinet_core::drawer::views::Standing;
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
                ("lapsed", Some(at)) => EntryState::Lapsed {
                    at: u64::try_from(at).expect("a stored position is not negative"),
                },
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

/// What the graph says of one doc in one drawer right now: whether the drawer reaches the doc
/// (a root or a live supply), the signer that lists it if a current curator signed one, and
/// whether a current curator hides it.
pub(super) struct Verdict {
    drawer: Vec<u8>,
    doc: Identifier,
    /// An owned root or a live supply into Shared exists. It grants no listing by itself.
    pub(super) accepted: bool,
    listed: Option<(EntryKind, Identifier)>,
    pub(super) hidden: bool,
}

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

fn doc_id(doc: Identifier) -> DocId {
    crate::hive::doc_id(DocumentId::from(doc))
}

impl Listing {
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
    /// its rows, then rejudge the whole drawer ([`Self::resync`]). Calling it again after a
    /// descriptor rewrite replaces the nodes followed.
    pub async fn track(&self, open: &OpenDrawer) -> Result<(), ListingError> {
        let reference = open.reference();
        let drawer = bytes(node(reference.drawer.node()));
        let descriptor = open.descriptor();
        let followed = [
            (DRAWER, Some(reference.drawer.node())),
            (SHARED, descriptor.role(&RoleKind::Shared)),
            (DELISTED, descriptor.role(&RoleKind::Delisted)),
            (CURATORS, descriptor.role(&RoleKind::Curators)),
            (MANAGERS, descriptor.role(&RoleKind::MemberManagers)),
            (OWNERS, descriptor.role(&RoleKind::Owners)),
        ];
        let tx = self.db.begin_write().await?;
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
            sqlite::put_inventory(&tx, inventory.doc.as_bytes().to_vec(), drawer.clone()).await?;
        }
        for (role, key) in followed {
            if let Some(key) = key {
                sqlite::put_node(&tx, bytes(node(key)), drawer.clone(), role.to_owned()).await?;
            }
        }
        tx.commit().await?;
        self.resync(reference.drawer).await?;
        // A drawer that starts being followed moves which drawers the node holds even when it lists
        // nothing yet, and no row is written for that: whoever keeps something per drawer reads the
        // drawers again, on the signal and on a batch that names no doc.
        self.changes.send_modify(|changes| *changes += 1);
        drop(self.moves.send(Arc::from([])));
        Ok(())
    }

    /// Rejudge every doc a drawer may list or has listed, as the graph stands now.
    pub async fn resync(&self, drawer: DrawerId) -> Result<(), ListingError> {
        let key = bytes(node(drawer.node()));
        let cursor = u64::try_from(sqlite::position(&self.db).await?.unwrap_or(0))
            .expect("a stored cursor is not negative");
        // only the page's head is wanted: where the sequence stands as this rejudgement reads it
        let at = self.hive.certificates_after(cursor, 1).await.head;
        let verdicts = self.judge_drawer(&key).await?;
        self.commit(verdicts, at, None).await
    }

    /// Walk one page of certificates. `true` if more remain past the cursor it committed.
    pub async fn step(&self) -> Result<bool, ListingError> {
        let cursor = u64::try_from(sqlite::position(&self.db).await?.unwrap_or(0))
            .expect("a stored cursor is not negative");
        let page = self.hive.certificates_after(cursor, PAGE).await;
        let through = page.through(PAGE);
        let mut single: BTreeSet<(Vec<u8>, Identifier)> = BTreeSet::new();
        let mut whole: BTreeSet<Vec<u8>> = BTreeSet::new();
        for entry in &page.entries {
            let (subject, audience, revoked) = match entry.touched {
                Touched::Delegation { subject, audience } => (subject, Some(audience), false),
                Touched::Revocation {
                    subject: Some(subject),
                    ..
                } => (subject, None, true),
                Touched::Revocation { subject: None, .. } => continue,
            };
            if let Some(audience) = audience {
                for row in sqlite::node_of(&self.db, bytes(audience)).await? {
                    if matches!(row.role.as_str(), DRAWER | SHARED | DELISTED) {
                        single.insert((row.drawer, subject));
                    }
                }
            }
            for row in sqlite::node_of(&self.db, bytes(subject)).await? {
                if matches!(row.role.as_str(), CURATORS | MANAGERS | OWNERS) {
                    whole.insert(row.drawer);
                }
            }
            if revoked {
                for drawer in sqlite::drawers_with_doc(&self.db, bytes(subject)).await? {
                    single.insert((drawer, subject));
                }
            }
        }
        let mut verdicts = Vec::new();
        for drawer in &whole {
            verdicts.extend(self.judge_drawer(drawer).await?);
        }
        for (drawer, doc) in single.iter().filter(|(drawer, _)| !whole.contains(drawer)) {
            verdicts.extend(self.judge_followed(drawer, *doc).await?);
        }
        self.commit(verdicts, through, Some(through)).await?;
        Ok(through < page.head)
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
    pub async fn head(&self) -> Result<u64, ListingError> {
        let cursor = u64::try_from(sqlite::position(&self.db).await?.unwrap_or(0))
            .expect("a stored cursor is not negative");
        Ok(self.hive.certificates_after(cursor, 1).await.head)
    }

    /// How `who` stands in a followed drawer now: an owner if they hold Admin over its Owners
    /// role, else a member at the level they hold over the Drawer node, else `None`.
    pub async fn standing(
        &self,
        who: Identifier,
        drawer: DrawerId,
    ) -> Result<Option<Standing>, ListingError> {
        let nodes = self.nodes(&bytes(node(drawer.node()))).await?;
        if let Some(owners) = nodes.get(OWNERS)
            && self.hive.standing(*owners, &[who]).await[0] >= Some(keyline::power::Power::Admin)
        {
            return Ok(Some(Standing::Owner));
        }
        let Some(drawer_node) = nodes.get(DRAWER) else {
            return Ok(None);
        };
        Ok(match self.hive.standing(*drawer_node, &[who]).await[0] {
            Some(keyline::power::Power::Read) => Some(Standing::Member {
                level: MemberLevel::Read,
            }),
            Some(keyline::power::Power::Edit | keyline::power::Power::Admin) => {
                Some(Standing::Member {
                    level: MemberLevel::Edit,
                })
            }
            Some(keyline::power::Power::Relay) | None => None,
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

    /// Verdicts for every doc a drawer has a delegation into, or a row for.
    async fn judge_drawer(&self, drawer: &[u8]) -> Result<Vec<Verdict>, ListingError> {
        let nodes = self.nodes(drawer).await?;
        let ours: BTreeSet<Identifier> = nodes.values().copied().collect();
        let mut docs: BTreeSet<Identifier> = BTreeSet::new();
        for role in [DRAWER, SHARED] {
            if let Some(into) = nodes.get(role) {
                for supplied in self.hive.supplies_into(*into).await {
                    if !ours.contains(&supplied.subject) {
                        docs.insert(supplied.subject);
                    }
                }
            }
        }
        for row in sqlite::entries(&self.db, drawer.to_vec()).await? {
            docs.insert(identifier(&row.doc));
        }
        let mut verdicts = Vec::new();
        for doc in docs {
            verdicts.extend(self.judge_followed(drawer, doc).await?);
        }
        Ok(verdicts)
    }

    /// The graph's verdict on one doc in one drawer as the certificates stand now, for a caller
    /// that must know what is missing before it signs anything ([`super::host::KeylineDrawers::add_doc`]).
    /// `None` if the drawer's nodes are not followed.
    pub(super) async fn judge(
        &self,
        drawer: DrawerId,
        doc: DocumentId,
    ) -> Result<Option<Verdict>, ListingError> {
        let node = node(drawer.node()).to_bytes();
        self.judge_followed(&node, Identifier::from(doc)).await
    }

    async fn judge_followed(
        &self,
        drawer: &[u8],
        doc: Identifier,
    ) -> Result<Option<Verdict>, ListingError> {
        let nodes = self.nodes(drawer).await?;
        let (Some(drawer_node), Some(curators)) = (nodes.get(DRAWER), nodes.get(CURATORS)) else {
            return Ok(None);
        };
        let about = self
            .hive
            .delegations_about(&[doc])
            .await
            .remove(&doc)
            .unwrap_or_default();
        let mut verdict = Verdict {
            drawer: drawer.to_vec(),
            doc,
            accepted: false,
            listed: None,
            hidden: false,
        };
        // Check the actual edge, not the drawer's aggregate standing: a moderation
        // certificate can itself leave a route to the doc after a supply is cut.
        let rooted = about.iter().any(|edge| {
            edge.issuer == doc && edge.audience == *drawer_node && edge.conveys >= Some(Power::Edit)
        });
        let shared = nodes.get(SHARED);
        let supply = |edge: &Delegated| {
            shared == Some(&edge.audience)
                && matches!(edge.power, Power::Read | Power::Edit)
                && edge.conveys >= Some(Power::Read)
        };
        let kind = if rooted {
            Some(EntryKind::Owned)
        } else if about.iter().any(supply) {
            Some(EntryKind::Shared)
        } else {
            None
        };
        verdict.accepted = kind.is_some();

        // A delisting is judged even when no route is left: the row then reads `lapsed`, not
        // `delisted`, so a later Add must still find the decision here, before it grants.
        let delisted = nodes.get(DELISTED);
        let judgments = about.iter().filter(|edge| {
            // A curator's own qualifying supply is also their signature on a shared
            // add. A different supplier needs a separate target-curator attestation.
            // Existing live Read judgments still need the independent evidence above.
            let signal =
                edge.power == Power::Relay || (edge.power == Power::Read && edge.conveys.is_some());
            edge.issuer != doc
                && ((signal && (edge.audience == *drawer_node || delisted == Some(&edge.audience)))
                    || (kind == Some(EntryKind::Shared) && supply(edge)))
        });
        let issuers: Vec<_> = judgments.clone().map(|edge| edge.issuer).collect();
        let standing = self.hive.standing(*curators, &issuers).await;
        for (edge, power) in judgments.zip(standing) {
            if !power.is_some_and(Power::is_editor) {
                continue;
            }
            if delisted == Some(&edge.audience) {
                verdict.hidden = true;
            } else if let Some(kind) = kind
                && verdict
                    .listed
                    .is_none_or(|(_, signer)| edge.issuer < signer)
            {
                // Every replica chooses the lowest signer, independent of delivery order.
                verdict.listed = Some((kind, edge.issuer));
            }
        }
        Ok(Some(verdict))
    }

    /// Write the verdicts' rows and, if `cursor` is given, move the cursor, in one transaction.
    /// A doc with no curator's signature that was listed before lapses at `at`; one never listed
    /// leaves no row.
    async fn commit(
        &self,
        verdicts: Vec<Verdict>,
        at: u64,
        cursor: Option<u64>,
    ) -> Result<(), ListingError> {
        let mut moved = Vec::new();
        let mut tx = self.db.begin_write().await?;
        for verdict in verdicts {
            let doc_id = doc_id(verdict.doc);
            let (drawer, doc) = (verdict.drawer, bytes(verdict.doc));
            let before = sqlite::entry(&tx, drawer.clone(), doc.clone()).await?;
            let (kind, state, signer, lapsed_at) = match (verdict.listed, before) {
                (Some((kind, signer)), _) => (
                    kind,
                    if verdict.hidden { "delisted" } else { "listed" },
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
                &tx,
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
        let written = !moved.is_empty();
        if written {
            self.index
                .listing_moved(&mut tx, moved.iter().cloned())
                .await
                .map_err(|error| ListingError::Index(format!("{error:#}")))?;
        }
        if let Some(cursor) = cursor {
            sqlite::set_position(
                &tx,
                i64::try_from(cursor).expect("a cursor fits an integer"),
            )
            .await?;
        }
        tx.commit().await?;
        if written {
            self.index.listing_committed();
            self.changes.send_modify(|changes| *changes += 1);
            // Whoever follows the moves is not owed one: with no receiver there is nobody to tell.
            drop(self.moves.send(moved.into()));
        }
        Ok(())
    }
}

#[cfg(test)]
mod inclusion;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keyline_drawers::descriptor_doc;
    use crate::keyline_drawers::found::NewDrawer;
    use crate::keyline_drawers::found::Reserved;
    use crate::keyline_drawers::found::found_drawer;
    use crate::keyline_drawers::realm::Realm;
    use crate::keyline_drawers::test_hive::node as test_node;
    use big_cabinet_core::drawer::node::DocKind;
    use big_cabinet_core::drawer::views::MemberLevel as Level;
    use big_hive::MembershipBatch;
    use big_hive::NewDoc;
    use big_hive::Plan;
    use big_hive::Principal;
    use keyline::power::Power;
    use std::convert::Infallible;

    /// A doc a person's device founds: rooted at Edit in each of `roots`, or in nothing but the
    /// device itself when there are none (a doc of one's own). A device is never a root of a doc
    /// that has an audience: keyhive lets a history start from a member of a root audience at Edit.
    async fn doc(
        hive: &Arc<Hive>,
        device: keyhive_core::principal::individual::id::IndividualId,
        roots: &[Identifier],
    ) -> DocumentId {
        let edges: Vec<_> = roots
            .iter()
            .map(|root| (Principal::Id(*root), Power::Edit))
            .collect();
        hive.create_doc(
            device,
            NewDoc {
                parents: Vec::new(),
                roots: (!edges.is_empty()).then_some(edges),
                content: None,
                reservation: None,
            },
        )
        .await
        .expect("the doc is founded")
    }

    /// `by` (an individual of the hive) supplies `doc` into `role`, signing it with their own
    /// standing over the doc.
    async fn supply(
        hive: &Arc<Hive>,
        by: keyhive_core::principal::individual::id::IndividualId,
        role: GroupKey,
        doc: DocumentId,
    ) {
        let mut batch = MembershipBatch::new();
        batch.add(node(role), doc, Power::Edit);
        let mut plan = Plan::<_, Infallible>::new(hive);
        plan.memberships(by, batch);
        hive.write_docs(plan).await.expect("the supply commits");
    }

    async fn listed(listing: &Listing, drawer: DrawerId) -> Vec<(DocId, EntryKind, EntryState)> {
        listing
            .entries(drawer)
            .await
            .unwrap()
            .into_iter()
            .map(|entry| (entry.doc, entry.kind, entry.state))
            .collect()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_doc_is_listed_by_its_curators_hidden_by_a_delisting_and_lapses_with_its_signer() {
        let test = test_node(5).await;
        let (hive, db) = (test.hive, test.db);
        let [owner, alice, carla, bob, dana] = [
            test.people[0],
            test.people[1],
            test.people[2],
            test.people[3],
            test.people[4],
        ];
        let reserved = Reserved::new(&hive);
        let owner_realm = owner.founder(&reserved);
        let founded = found_drawer(
            &hive,
            reserved,
            &owner_realm,
            NewDrawer {
                realm_default: false,
                accepts: DocKind::everything(),
            },
            descriptor_doc::stage,
        )
        .await
        .unwrap();
        let reference = founded.reference;
        let open = OpenDrawer::open(&hive, owner_realm, reference.clone())
            .await
            .unwrap();
        let [alice, carla, bob] = [
            alice.invitee(&hive, reference.drawer).await,
            carla.invitee(&hive, reference.drawer).await,
            bob.invitee(&hive, reference.drawer).await,
        ];
        let group = |realm: &Realm| Identifier::from_bytes(realm.group.0).unwrap();
        open.add_curator(group(&alice)).await.unwrap();
        open.add_curator(group(&carla)).await.unwrap();
        // Curators hold no read over Meta (the standard drawer gives it to Members and Relays), so a
        // curator who is to operate the drawer is a member too.
        for curator in [&alice, &carla] {
            open.add_member(group(curator), Level::Edit).await.unwrap();
        }
        open.add_member(group(&bob), Level::Edit).await.unwrap();
        let shared = open.descriptor().role(&RoleKind::Shared).unwrap();
        let drawer_node = node(reference.drawer.node());

        let listing = Listing::open(
            &hive,
            db.clone(),
            crate::keyline_drawers::test_hive::index(&db).await,
        )
        .await
        .unwrap();
        listing.track(&open).await.unwrap();
        assert!(listed(&listing, reference.drawer).await.is_empty());

        // Dana, outside the drawer, supplies a doc of her own into Shared. It is not listed: no
        // curator signed it. (A stranger cannot root a doc in the Drawer node at all any more: only
        // a member of the root audience starts a doc's history.)
        let dana_doc = doc(&hive, dana.device, &[]).await;
        supply(&hive, dana.device, shared, dana_doc).await;
        listing.catch_up().await.unwrap();
        assert!(listed(&listing, reference.drawer).await.is_empty());

        // A curator who owns a doc supplies it: listed Shared. An owner roots a doc in the drawer and
        // a curator attests it: listed Owned.
        let alice_doc = doc(&hive, alice.device, &[]).await;
        supply(&hive, alice.device, shared, alice_doc).await;
        let owned = doc(&hive, owner_realm.device, &[drawer_node]).await;
        let as_alice = OpenDrawer::open(&hive, alice, reference.clone())
            .await
            .unwrap();
        as_alice.attest(owned).await.unwrap();
        listing.catch_up().await.unwrap();
        let id = |doc: DocumentId| crate::hive::doc_id(doc);
        let mut want = vec![
            (id(alice_doc), EntryKind::Shared, EntryState::Listed),
            (id(owned), EntryKind::Owned, EntryState::Listed),
        ];
        want.sort_by_key(|(doc, ..)| doc.clone());
        assert_eq!(listed(&listing, reference.drawer).await, want);
        assert!(
            listed(&listing, reference.drawer)
                .await
                .iter()
                .all(|(doc, ..)| *doc != id(dana_doc))
        );

        // A curator de-lists the owned doc: hidden, and members still reach it.
        let as_carla = OpenDrawer::open(&hive, carla, reference.clone())
            .await
            .unwrap();
        as_carla.delist(owned).await.unwrap();
        listing.catch_up().await.unwrap();
        let state = |entries: Vec<(DocId, EntryKind, EntryState)>, doc: DocumentId| {
            entries
                .into_iter()
                .find(|(d, ..)| *d == id(doc))
                .map(|(.., s)| s)
        };
        assert_eq!(
            state(listed(&listing, reference.drawer).await, owned),
            Some(EntryState::Delisted)
        );
        assert!(
            hive.agent_access_on(group(&bob), Identifier::from(owned))
                .await
                .is_some()
        );

        // Alice leaves Curators: what only she signed lapses, with her as the last good signer.
        // Her attestation of the owned doc dies too, but Carla's de-listing stands, and it was only
        // hers that listed it, so it lapses as well.
        open.remove_curator(group(&alice)).await.unwrap();
        listing.catch_up().await.unwrap();
        let entries = listing.entries(reference.drawer).await.unwrap();
        for doc in [alice_doc, owned] {
            let entry = entries.iter().find(|e| e.doc == id(doc)).unwrap();
            assert!(
                matches!(entry.state, EntryState::Lapsed { .. }),
                "{entry:?}"
            );
            assert_eq!(
                entry.signer,
                Identifier::from(alice.device),
                "the device signed"
            );
        }
        // Historical rows remain visible, but the doc is no longer listed: membership is gone,
        // while write authority stays with keyline (delisting revokes no one's access).
        assert!(
            listing
                .drawers_listing(&id(alice_doc))
                .await
                .unwrap()
                .contains(&reference.drawer)
        );
        assert!(
            !listing
                .is_listed(reference.drawer, &id(alice_doc))
                .await
                .unwrap()
        );

        // A survivor re-signs: listed again. A lapsed entry the user dismisses is gone.
        let carla_signs = OpenDrawer::open(&hive, carla, reference.clone())
            .await
            .unwrap();
        carla_signs.attest(owned).await.unwrap();
        listing.catch_up().await.unwrap();
        assert_eq!(
            state(listed(&listing, reference.drawer).await, owned),
            Some(EntryState::Delisted),
            "listed by Carla again, still hidden by her de-listing"
        );
        listing
            .dismiss(reference.drawer, &id(alice_doc))
            .await
            .unwrap();
        assert_eq!(
            state(listed(&listing, reference.drawer).await, alice_doc),
            None
        );

        // The walk is durable: a second listing over the same database resumes at the cursor.
        drop((open, as_alice, as_carla, carla_signs, listing));
        hive.shutdown().await;
    }
}
