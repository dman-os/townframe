//! A drawer's collection: what it lists, and adding, removing and sharing into it.
//!
//! Membership is what the drawer's verified roster documents state, read from their projection.
//! What anyone may do with an item is live Keyline authority. The two are never derived from each
//! other: listing grants nothing and removing revokes nothing.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use automerge::Automerge;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::dmeta::MultibaseKey;
use big_cabinet_core::dmeta::Uuid7;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::drawer::AddEntry;
use big_cabinet_core::drawer::Added;
use big_cabinet_core::drawer::Can;
use big_cabinet_core::drawer::Change;
use big_cabinet_core::drawer::DenyAction;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::DrawerChildEntry;
use big_cabinet_core::drawer::DrawerDocEntry;
use big_cabinet_core::drawer::Entry;
use big_cabinet_core::drawer::EntryError;
use big_cabinet_core::drawer::EntryPage;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::Item;
use big_cabinet_core::drawer::Level;
use big_cabinet_core::drawer::ListEntries;
use big_cabinet_core::drawer::MemberId;
use big_cabinet_core::drawer::RemoveEntry;
use big_cabinet_core::drawer::Removed;
use big_cabinet_core::drawer::Share;
use big_cabinet_core::drawer::ShareDoc;
use big_cabinet_core::drawer::ShareId;
use big_cabinet_core::drawer::Shared;
use big_cabinet_core::drawer::Unshare;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::RoleKind;
use big_cabinet_core::drawer::service::HostScope;
use big_cabinet_core::drawer::service::MemberStanding;
use big_cabinet_core::drawer::views::EntryKind;
use big_hive::DocEdit;
use big_hive::DocReservation;
use big_hive::Known;
use big_hive::MembershipBatch;
use big_hive::Plan;
use big_hive::Reach;
use big_hive::Resource;
use big_hive::certificates::Delegated;
use big_hive::coordinator::PlanError;
use big_hive::document::Rejected;
use futures::FutureExt;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::future::BoxFuture;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::group::id::GroupId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use sqlite_rs::SqlError;

use super::HostError;
use super::KeylineDrawers;
use super::repository;
use crate::authority::DomainAuthority;
use crate::doc::MAX_HOLD;
use crate::doc::access::Creation;
use crate::doc::commands;
use crate::doc::commands::Detail;
use crate::doc::commands::Kind;
use crate::doc::commands::Record;
use crate::doc::commands::State;
use crate::hive::DocHandle;
use crate::index::datum_set::RosterEntry;
use crate::keyline_drawers::access::access_at;
use crate::keyline_drawers::found::descriptor_by_edge;
use crate::keyline_drawers::found::founded_under;
use crate::keyline_drawers::invites::doc_ops::read_hydrated;
use crate::keyline_drawers::members::DrawerError;
use crate::keyline_drawers::members::OpenDrawer;
use crate::keyline_drawers::signed;

mod item_access;

#[cfg(test)]
#[path = "entries_tests.rs"]
mod tests;

/// The default page size of a snapshot listing, as the docs poll uses (`doc/observe.rs`).
const DEFAULT_ENTRY_PAGE: u32 = 256;

/// The most a grant for `access` on a drawer lets its holder do with an item there.
fn can_of_access(access: DrawerAccess) -> Can {
    match access {
        DrawerAccess::Admin | DrawerAccess::Write => Can::Edit,
        DrawerAccess::Read => Can::Read,
        DrawerAccess::Relay => Can::None,
    }
}

fn can_of_power(power: Option<Power>) -> Can {
    match power {
        Some(Power::Admin | Power::Edit) => Can::Edit,
        Some(Power::Read) => Can::Read,
        Some(Power::Relay) | None => Can::None,
    }
}

impl KeylineDrawers {
    /// What changed in the listing of a drawer after `after`, in the order it did, held open for up to
    /// `hold_ms` while nothing has. From 0 it is the listing itself. A target several rosters state is
    /// one entry, and a removal in any of them takes it out. With `removed`, what was taken out
    /// instead, which only a curator reviews.
    ///
    /// An entry comes again when who reads its document changes, because `youCan` may have.
    pub async fn list_entries(
        &self,
        caller: &DomainAuthority<HostScope>,
        params: ListEntries,
    ) -> Result<EntryPage, HostError> {
        let drawer = params.drawer;
        let mut open = self.open_drawer(drawer).await?;
        if params.removed {
            require_curator(&open).await?;
        }
        let limit = match params.limit {
            0 => DEFAULT_ENTRY_PAGE,
            limit => limit,
        };
        let limit = usize::try_from(limit).expect("a page size fits usize");
        let hold = Duration::from_millis(u64::from(params.hold_ms)).min(MAX_HOLD);
        let deadline = n0_future::time::Instant::now() + hold;
        // Taken before the first read, so that what commits during one ends the wait after it.
        let mut moves = self.index.subscribe_changes();
        let mut through = params.after;
        let mut waited = false;
        let (items, more) = loop {
            moves.borrow_and_update();
            let (changes, more) = self
                .index
                .entries_after(drawer, params.removed, through, limit)
                .await
                .map_err(repository)?;
            if let Some(last) = changes.last() {
                through = last.position;
            }
            // A name in a roster need not be a document's.
            let items: Vec<(Item, bool, Option<String>)> = changes
                .into_iter()
                .filter_map(|change| {
                    let (target, item) = item_of(&change.key)?;
                    crate::hive::document_id(&target).ok()?;
                    Some((item, change.present, change.added_by))
                })
                .collect();
            if more || !items.is_empty() {
                break (items, more);
            }
            let left = deadline.saturating_duration_since(n0_future::time::Instant::now());
            if left.is_zero()
                || n0_future::time::timeout(left, moves.changed())
                    .await
                    .is_err()
            {
                break (items, more);
            }
            waited = true;
        };
        if waited && !items.is_empty() {
            // The seat may have been lost or changed since.
            open = self.open_drawer(drawer).await?;
            if params.removed {
                require_curator(&open).await?;
            }
        }
        let here = items
            .iter()
            .filter(|(_, present, _)| *present)
            .map(|(item, _, added_by)| (item.clone(), added_by.clone()))
            .collect();
        let mut entries = self.entries_of(&open, caller, here).await?.into_iter();
        let changes = items
            .into_iter()
            .map(|(item, present, _)| {
                if present {
                    Change::put(entries.next().expect("one item is one entry"))
                } else {
                    Change::gone(item)
                }
            })
            .collect();
        Ok(EntryPage {
            changes,
            through,
            caught_up: !more,
            complete: params.after == 0 && !more,
        })
    }

    /// How `doc`, reserved and not founded yet, comes to be owned and listed by the drawer `open`
    /// names. The seat has to be a curator there: the hive refuses the entry otherwise.
    pub(in crate::keyline_drawers) async fn creation(
        &self,
        open: &OpenDrawer,
        doc: &DocId,
    ) -> Result<Creation, HostError> {
        let individual = open.acting().device;
        let roster = crate::hive::doc_id(open.verified_roster_source().await?);
        // A drawer that just admitted this node can be written to before the follower has read
        // which rosters it selects, and the listing would leave the new document out until then.
        let drawer = open.drawer();
        if !self
            .index
            .roster_docs(drawer)
            .await
            .map_err(repository)?
            .contains(&roster)
        {
            self.refresh_rosters(open).await?;
        }
        let key = DatumKey::from_text(DrawerDocEntry::ID, doc.to_string())
            .expect("a document id is a valid slot");
        let (handle, listing) =
            signed::prepare_new(&self.hive, individual, &roster, key, list(None))
                .await
                .map_err(repository)?;
        Ok(Creation {
            individual,
            root: open.node(),
            roster,
            handle,
            listing,
            index: Arc::clone(&self.index),
        })
    }

    /// Found the reserved document with `history`, owned and listed by the drawer `open` names.
    pub(in crate::keyline_drawers) async fn found_in(
        &self,
        open: &OpenDrawer,
        reservation: &DocReservation,
        history: Automerge,
    ) -> Result<DocId, HostError> {
        let doc = crate::hive::doc_id(reservation.id());
        let creation = self.creation(open, &doc).await?;
        let founded = crate::doc::create::found(
            &self.hive,
            creation.individual,
            Some(creation),
            reservation,
            history,
            None,
        )
        .await?;
        assert!(founded, "only a command id that is taken stops a founding");
        Ok(doc)
    }

    /// `items` as entries of the drawer. `youCan` is what this node's own seat in this drawer may do,
    /// cut to what the caller's grant covers: a stronger seat in another drawer is not used silently.
    /// It may do nothing with a child drawer whose certificates have not reached this node, or with a
    /// document this drawer keeps about itself.
    async fn entries_of(
        &self,
        open: &OpenDrawer,
        caller: &DomainAuthority<HostScope>,
        items: Vec<(Item, Option<String>)>,
    ) -> Result<Vec<Entry>, HostError> {
        let drawer = open.drawer();
        let node = open.node();
        let seat = Identifier::from(open.acting().device);
        let most = narrowed(caller).map_or(Can::Edit, |scope| {
            scope
                .drawers
                .get(&drawer)
                .map_or(Can::None, |access| can_of_access(*access))
        });
        let by_device = self.added_by_map(open, &items).await?;
        let owners = self.owners_of(drawer).await?;
        let mut nodes = Vec::with_capacity(items.len());
        for (item, _) in &items {
            nodes.push(self.node_of_item(item).await?);
        }
        let known: Vec<Identifier> = nodes.iter().copied().flatten().collect();
        let asks: Vec<(Identifier, Identifier)> = known.iter().map(|node| (seat, *node)).collect();
        let about = self.hive.delegations_about(&known).await;
        let held: BTreeMap<Identifier, Option<Power>> = known
            .iter()
            .copied()
            .zip(self.hive.standing_over(&asks).await)
            .collect();
        Ok(items
            .into_iter()
            .zip(nodes)
            .map(|((item, added_by), target)| {
                let edges = target.map_or(&[][..], |target| &about[&target]);
                let own = owners.is_some_and(|owners| founded_under(edges, owners));
                let power = target.filter(|_| !own).and_then(|target| held[&target]);
                // Rooted in this drawer when it was created, so the drawer owns it.
                let owned = edges.iter().any(|edge| {
                    edge.issuer == edge.subject
                        && edge.audience == node
                        && edge.conveys >= Some(Power::Edit)
                });
                let added_by = added_by
                    .as_deref()
                    .and_then(device_id)
                    .and_then(|device| by_device.get(&device).copied().flatten());
                Entry {
                    item,
                    you_can: can_of_power(power).min(most),
                    origin: if owned {
                        EntryKind::Owned
                    } else {
                        EntryKind::Shared
                    },
                    added_by,
                }
            })
            .collect())
    }

    /// Maps each device public key directly granted `Edit` or higher under a unique recorded
    /// member proxy of `open` to that member id. Ambiguous devices (matching more than one proxy)
    /// map to `None`.
    async fn added_by_map(
        &self,
        open: &OpenDrawer,
        items: &[(Item, Option<String>)],
    ) -> Result<BTreeMap<Identifier, Option<MemberId>>, HostError> {
        if items.iter().all(|(_, added_by)| added_by.is_none()) {
            return Ok(BTreeMap::new());
        }
        let members = open.recorded_members().await?;
        let proxies: Vec<Identifier> = members
            .into_iter()
            .map(|group| Identifier::from_bytes(group.0).expect("a member is a valid key"))
            .collect();
        if proxies.is_empty() {
            return Ok(BTreeMap::new());
        }
        let mut by_device = BTreeMap::new();
        for (proxy, direct) in self.hive.members_of(&proxies, Reach::Direct).await {
            let member = MemberId(GroupKey(proxy.to_bytes()));
            for (who, power) in direct {
                if power >= Power::Edit {
                    by_device
                        .entry(who)
                        .and_modify(|owner| *owner = None)
                        .or_insert(Some(member));
                }
            }
        }
        Ok(by_device)
    }

    /// The node an item's grants are on: the document itself, or the Drawer node of a child drawer.
    /// `None` for one this node cannot tell yet.
    async fn node_of_item(&self, item: &Item) -> Result<Option<Identifier>, HostError> {
        match item {
            Item::Doc(item) => Ok(Some(crate::hive::document_id(&item.doc)?.into())),
            Item::Drawer(item) => self.node_of(item.drawer).await,
            Item::Unknown(_) => Ok(None),
        }
    }
}

/// Decode a stored multibase device public key into its Keyline identifier.
fn device_id(key: &str) -> Option<Identifier> {
    let key: MultibaseKey = key.parse().ok()?;
    Identifier::from_bytes(*key.as_bytes()).ok()
}

/// The target and item a roster datum states, or `None` for a slot that names neither.
fn item_of(key: &DatumKey) -> Option<(DocId, Item)> {
    let target: DocId = std::str::from_utf8(key.slot_bytes()).ok()?.parse().ok()?;
    let item = match key.tag().as_str() {
        DrawerDocEntry::ID => Item::doc(target.clone()),
        DrawerChildEntry::ID => Item::drawer(DrawerId::of(&target)?),
        _ => return None,
    };
    Some((target, item))
}

/// What a write acts on. Refuses unknown members, because a write must understand the item.
struct Target {
    key: DatumKey,
    /// The id its entry has: the document's own, or the child drawer's.
    doc: DocId,
}

fn target(item: &Item) -> Result<Target, EntryError> {
    let (tag, doc) = match item {
        Item::Doc(item) => (DrawerDocEntry::ID, item.doc.clone()),
        Item::Drawer(item) => (DrawerChildEntry::ID, item.drawer.doc()),
        Item::Unknown(_) => return Err(EntryError::Invalid),
    };
    crate::hive::document_id(&doc).map_err(|_| EntryError::Invalid)?;
    Ok(Target {
        key: DatumKey::from_text(tag, doc.to_string()).map_err(|_| EntryError::Invalid)?,
        doc,
    })
}

fn access_of(level: Level) -> DrawerAccess {
    match level {
        Level::Read => DrawerAccess::Read,
        Level::Edit => DrawerAccess::Write,
    }
}

/// The scope of a caller that may only use the drawers its handle names. Anybody else speaks for the
/// whole node, and no drawer bounds them.
fn narrowed(caller: &DomainAuthority<HostScope>) -> Option<&HostScope> {
    match caller {
        DomainAuthority::Scoped(scope) if !scope.drawer_steward => Some(scope),
        _ => None,
    }
}

/// What this node's seats would do for a caller goes past what the caller may do. These say no
/// before a seat signs anything.
impl KeylineDrawers {
    /// Refuse a name that is not a document's, and a document `drawer` keeps about itself. Giving a
    /// drawer's own documents away, or listing them for everyone who holds a handle on it, would
    /// hand out the seat's own office there.
    async fn require_content(
        &self,
        drawer: DrawerId,
        doc: DocumentId,
        known: &[Option<Known>],
    ) -> Result<(), HostError> {
        if !known.contains(&self.hive.known_as(doc.into()).await) {
            return Err(EntryError::Invalid.into());
        }
        let owners = self.owners_of(drawer).await?;
        let node = Identifier::from(doc);
        let about = self.hive.delegations_about(&[node]).await;
        if owners.is_some_and(|owners| founded_under(&about[&node], owners)) {
            return Err(EntryError::Invalid.into());
        }
        Ok(())
    }

    /// What `scope` lets its holder do with `doc` through `drawer`, which has to list it. A handle
    /// that may change what the drawer lists also covers what was taken out, to add it back.
    async fn scope_over(
        &self,
        scope: &HostScope,
        drawer: DrawerId,
        doc: &DocId,
    ) -> Result<Option<DrawerAccess>, HostError> {
        let Some(access) = scope.drawers.get(&drawer).copied() else {
            return Ok(None);
        };
        let key = target(&Item::doc(doc.clone()))?.key;
        let state = self.index.listing_state(drawer, &key).await;
        let stated = state.map_err(repository)?.is_some_and(|state| {
            if state.removed {
                access >= DrawerAccess::Write
            } else {
                state.listed
            }
        });
        let Some(realm) = self.realms.get(drawer).await?.filter(|_| stated) else {
            return Ok(None);
        };
        let node = crate::hive::document_id(doc)?.into();
        let power = self.hive.standing(node, &[realm.device.into()]).await[0];
        Ok(access_at(power).map(|held| held.min(access)))
    }

    /// Refuse `caller` an `add` it could use to reach more than it does. Everybody whose handle names
    /// the drawer gets what its seat holds on the item, this caller too.
    async fn require_may_add(
        &self,
        caller: &DomainAuthority<HostScope>,
        open: &OpenDrawer,
        params: &AddEntry,
    ) -> Result<(), HostError> {
        let drawer = open.drawer();
        let share = match &params.share {
            Share::None(_) => None,
            Share::Grant(share) => Some(share),
            Share::Unknown(_) => return Err(EntryError::Invalid.into()),
        };
        let doc = match &params.item {
            Item::Doc(item) => &item.doc,
            Item::Drawer(child) => {
                let (Some(share), Some(_)) = (share, narrowed(caller)) else {
                    return Ok(());
                };
                let key = target(&params.item)?.key;
                let state = self.index.listing_state(share.from, &key).await;
                let listed = |state: RosterEntry| state.listed && !state.removed;
                return if child.drawer == share.from
                    || state.map_err(repository)?.is_some_and(listed)
                {
                    Ok(())
                } else {
                    Err(EntryError::Denied {
                        action: DenyAction::Share,
                    }
                    .into())
                };
            }
            Item::Unknown(_) => return Err(EntryError::Invalid.into()),
        };
        let document = crate::hive::document_id(doc).map_err(|_| EntryError::Invalid)?;
        // A document of another node may be listed before anything of it has arrived here.
        let known = [Some(Known::Document), None];
        self.require_content(drawer, document, &known).await?;
        if let Some(share) = share {
            self.require_may_share(caller, share.from, document, doc, share.level)
                .await?;
        }
        let Some(scope) = narrowed(caller) else {
            return Ok(());
        };
        let seat = Identifier::from(open.acting().device);
        let power = self.hive.standing(document.into(), &[seat]).await[0];
        let gives = access_at(power).unwrap_or(DrawerAccess::Read);
        for named in scope.drawers.keys() {
            if self.scope_over(scope, *named, doc).await? >= Some(gives) {
                return Ok(());
            }
        }
        Err(EntryError::Denied {
            action: DenyAction::Curate,
        }
        .into())
    }

    /// Whether `made` is on something a share can be on. The seat signs other edges too, and an id is
    /// only text.
    async fn is_shareable(&self, seat: &OpenDrawer, made: &Made) -> Result<bool, HostError> {
        Ok(match made.resource {
            Resource::Doc(doc) => {
                let document = [Some(Known::Document)];
                match self.require_content(made.from, doc, &document).await {
                    Ok(()) => true,
                    Err(HostError::Entry(EntryError::Invalid)) => false,
                    Err(error) => return Err(error),
                }
            }
            _ => {
                let links = seat.descriptor().role(&RoleKind::Links);
                let subject = made.subject();
                links.is_some_and(|links| links.0 == subject.to_bytes())
                    || descriptor_by_edge(&self.hive, subject).await.is_some()
            }
        })
    }

    /// Refuse to give away `doc` from `from` unless it is content the caller itself has there, at
    /// `level` or more.
    async fn require_may_share(
        &self,
        caller: &DomainAuthority<HostScope>,
        from: DrawerId,
        document: DocumentId,
        doc: &DocId,
        level: Level,
    ) -> Result<(), HostError> {
        self.require_content(from, document, &[Some(Known::Document)])
            .await?;
        if let Some(scope) = narrowed(caller)
            && self.scope_over(scope, from, doc).await? < Some(access_of(level))
        {
            return Err(EntryError::Denied {
                action: DenyAction::Share,
            }
            .into());
        }
        Ok(())
    }
}

/// Refuse a caller whose seat may not change what the drawer lists.
pub(super) async fn require_curator(open: &OpenDrawer) -> Result<(), HostError> {
    if open.is_curator().await? {
        return Ok(());
    }
    Err(EntryError::Denied {
        action: DenyAction::Curate,
    }
    .into())
}

type RosterEdit = (DocHandle, DocEdit<(), SqlError>);

/// The state of an entry, edited as JSON so that fields a newer build wrote beside it survive.
/// `docEntry` and `childEntry` have the same shape.
fn is_listed(value: &serde_json::Value) -> bool {
    value["empty"] == true
}

fn list(value: Option<serde_json::Value>) -> serde_json::Value {
    let mut value = value.unwrap_or_else(|| serde_json::json!({}));
    value["empty"] = true.into();
    value["removals"] = serde_json::json!({});
    value
}

/// Take the removals this edit has seen off `value`, and say whether there were any.
fn clear_removals(value: &mut serde_json::Value) -> bool {
    let seen = value["removals"]
        .as_object()
        .is_some_and(|removals| !removals.is_empty());
    if seen {
        value["removals"] = serde_json::json!({});
    }
    seen
}

fn remove(value: Option<serde_json::Value>, id: &str, at: jiff::Timestamp) -> serde_json::Value {
    let mut value = value.unwrap_or_else(|| serde_json::json!({ "removals": {} }));
    value["removals"][id] = serde_json::to_value(at).expect("a timestamp serializes");
    value
}

/// The edits that list `key`: state it on the root, and take every removal they see off each shard.
/// A removal that lands after the sources are read moves their heads and refuses the plan, so none
/// is ever cleared unseen.
async fn listing_edits(
    drawers: &KeylineDrawers,
    device: IndividualId,
    sources: &[DocId],
    key: &DatumKey,
) -> Result<Vec<RosterEdit>, HostError> {
    let (root, shards) = sources.split_first().expect("a drawer has a root roster");
    let mut edits = Vec::new();
    edits.extend(
        signed::prepare_update(&drawers.hive, device, root, key.clone(), |value| {
            Ok(Some(list(value)))
        })
        .await
        .map_err(repository)?,
    );
    for shard in shards {
        edits.extend(
            signed::prepare_update(&drawers.hive, device, shard, key.clone(), |value| {
                Ok(value.and_then(|mut value| clear_removals(&mut value).then_some(value)))
            })
            .await
            .map_err(repository)?,
        );
    }
    Ok(edits)
}

/// The grant a [`ShareId`] names: what the seat in one drawer gave one audience on one resource. It
/// holds the edge's own ends, not the request's, so that a grant can still be withdrawn after the
/// drawer it was made into changes its roles.
pub(in crate::keyline_drawers) struct Made {
    pub from: DrawerId,
    audience: Identifier,
    resource: Resource,
}

impl Made {
    fn subject(&self) -> Identifier {
        match self.resource {
            Resource::Doc(doc) => doc.into(),
            Resource::Group(group) => group.into(),
            Resource::Founded(_) => unreachable!("a grant is on something that exists"),
        }
    }

    fn id(&self) -> ShareId {
        let kind = match self.resource {
            Resource::Doc(_) => "doc",
            _ => "drawer",
        };
        let key = |id: Identifier| GroupKey(id.to_bytes());
        format!(
            "{}:{}:{kind}:{}",
            self.from,
            key(self.audience),
            key(self.subject())
        )
        .try_into()
        .expect("three ids fit in a grant id")
    }

    /// `None` for an id no grant of any node has.
    pub fn parse(id: &ShareId) -> Option<Self> {
        let who = |text: &str| Identifier::from_bytes(text.parse::<GroupKey>().ok()?.0).ok();
        let mut parts = id.as_str().split(':');
        let from = parts.next()?.parse().ok()?;
        let audience = who(parts.next()?)?;
        let kind = parts.next()?;
        let subject = who(parts.next()?)?;
        let resource = match kind {
            "doc" => Resource::from(DocumentId::from(subject)),
            "drawer" => Resource::from(GroupId::from(subject)),
            _ => return None,
        };
        parts.next().is_none().then_some(Self {
            from,
            audience,
            resource,
        })
    }

    /// The edges `by` issued that are this grant.
    async fn edges(&self, drawers: &KeylineDrawers, by: IndividualId) -> Vec<Delegated> {
        let subject = self.subject();
        let mut about = drawers.hive.delegations_about(&[subject]).await;
        let mut edges = about.remove(&subject).unwrap_or_default();
        edges.retain(|edge| edge.issuer == by.into() && edge.audience == self.audience);
        edges
    }
}

/// Membership changes one seat signs.
struct Signed {
    by: IndividualId,
    batch: MembershipBatch,
}

fn power_of(level: Level) -> Power {
    match level {
        Level::Read => Power::Read,
        Level::Edit => Power::Edit,
    }
}

/// Refuse to share more than `seat` holds on `item`, rather than lower it.
async fn require_held(
    drawers: &KeylineDrawers,
    seat: &OpenDrawer,
    item: Identifier,
    power: Power,
) -> Result<(), HostError> {
    let signer = Identifier::from(seat.acting().device);
    if drawers.hive.standing(item, &[signer]).await[0] < Some(power) {
        return Err(EntryError::Denied {
            action: DenyAction::Share,
        }
        .into());
    }
    Ok(())
}

/// What `seat` still has to sign to make the grant `made` at `power`: `None` when it already did, so
/// a retry after a crash does not pile up another.
async fn unsigned(
    drawers: &KeylineDrawers,
    seat: &OpenDrawer,
    made: &Made,
    power: Power,
) -> Option<Signed> {
    let by = seat.acting().device;
    let edges = made.edges(drawers, by).await;
    if edges.iter().any(|edge| edge.conveys >= Some(power)) {
        return None;
    }
    let mut batch = MembershipBatch::new();
    batch.add(made.audience, made.resource, power);
    Some(Signed { by, batch })
}

/// Share `target` from `from` into the drawer `into`: the grant's id, and what is left to sign.
async fn grant(
    drawers: &KeylineDrawers,
    into: &OpenDrawer,
    item: &Item,
    level: Level,
    from: DrawerId,
) -> Result<(ShareId, Option<Signed>), HostError> {
    let drawer = into.drawer();
    let power = power_of(level);
    let other;
    let seat = if from == drawer {
        into
    } else {
        other = drawers.open_drawer(from).await?;
        &other
    };
    // A drawer whose certificates have not arrived is one the seat holds nothing on.
    let node = drawers
        .node_of_item(item)
        .await?
        .ok_or(EntryError::Denied {
            action: DenyAction::Share,
        })?;
    require_held(drawers, seat, node, power).await?;
    let (audience, resource) = match item {
        Item::Doc(_) => {
            let shared = into.role_node(RoleKind::Shared)?;
            (
                Identifier::from_bytes(shared.0).expect("a role is a valid key"),
                Resource::from(DocumentId::from(node)),
            )
        }
        Item::Drawer(child) => {
            // A drawer with managed links takes its parents through them, so its managers can cut
            // one. Without, or without standing there, the grant is on the drawer itself.
            let links = if child.drawer == from {
                seat.descriptor().role(&RoleKind::Links)
            } else {
                None
            }
            .map(|links| Identifier::from_bytes(links.0).expect("a role is a valid key"));
            let subject = match links {
                Some(links) if require_held(drawers, seat, links, power).await.is_ok() => links,
                _ => node,
            };
            (into.node(), Resource::from(GroupId::from(subject)))
        }
        Item::Unknown(_) => return Err(EntryError::Invalid.into()),
    };
    let made = Made {
        from,
        audience,
        resource,
    };
    let signed = unsigned(drawers, seat, &made, power).await;
    Ok((made.id(), signed))
}

/// Why nothing of a plan was written.
fn refused(error: PlanError<SqlError, SqlError>) -> HostError {
    match error {
        PlanError::Denied { .. }
        | PlanError::Refused {
            why: Rejected::Denied | Rejected::Unreadable,
            ..
        } => EntryError::Denied {
            action: DenyAction::Curate,
        }
        .into(),
        PlanError::Membership { .. } => EntryError::Denied {
            action: DenyAction::Share,
        }
        .into(),
        PlanError::KeysUnavailable => EntryError::Unavailable.into(),
        other => repository(format!("{other:?}")),
    }
}

/// Commit the roster edits `edits` prepares, the grants `signed`, and the command's receipt in one
/// plan. Edits and grants are signed by one seat, because a membership batch has one signer. A roster that moved since it was read is read and signed again: each round means
/// another edit won. An id that was taken in between writes nothing, and the caller answers from the
/// row that took it.
async fn commit<'a>(
    drawers: &KeylineDrawers,
    device: IndividualId,
    signed: Option<&Signed>,
    edits: impl Fn() -> BoxFuture<'a, Result<Vec<RosterEdit>, HostError>> + Send,
    done: Record,
) -> Result<(), HostError> {
    loop {
        let edits = edits().await?;
        if edits.is_empty() && signed.is_none() {
            return match drawers.commands.record(&done).await {
                Ok(()) | Err(SqlError::NoRows) => Ok(()),
                Err(error) => Err(error.into()),
            };
        }
        let mut plan = Plan::new(&drawers.hive);
        if let Some(signed) = signed {
            plan.memberships(signed.by, signed.batch.clone());
        }
        for (handle, edit) in edits {
            plan.edit(&handle, device, edit);
        }
        commands::record_in(&mut plan, done.clone());
        match drawers.hive.write_docs(plan).await {
            Ok(_) | Err(PlanError::Rows(SqlError::NoRows)) => return Ok(()),
            Err(PlanError::Refused {
                why: Rejected::HeadsMoved { .. },
                ..
            }) => {}
            Err(error) => return Err(refused(error)),
        }
    }
}

/// One write command of this service, matched against the ledger.
pub(in crate::keyline_drawers) struct Command {
    pub id: CommandId,
    pub kind: Kind,
    pub actor: Uuid7,
    pub digest: [u8; 32],
}

impl Command {
    /// The receipt this command already committed, if it did.
    pub async fn receipt(&self, drawers: &KeylineDrawers) -> Result<Option<Detail>, HostError> {
        let Some(row) = drawers.commands.get(&self.id).await? else {
            return Ok(None);
        };
        if row.kind != self.kind || row.actor != self.actor || row.digest != self.digest {
            return Err(EntryError::CommandReused {
                command: self.id.clone(),
            }
            .into());
        }
        Ok(Some(
            row.detail.expect("an entry command stores its receipt"),
        ))
    }

    pub fn record(&self, document: DocId, detail: Detail) -> Record {
        Record {
            command: self.id.clone(),
            kind: self.kind,
            digest: self.digest,
            actor: self.actor,
            document,
            detail: Some(detail),
            state: State::Done,
            heads: Vec::new(),
        }
    }
}

/// The drawer's verified roster documents, the root first.
async fn roster_sources(open: &OpenDrawer) -> Result<Vec<DocId>, HostError> {
    let chain: Vec<DocumentId> = open.verified_roster_chain().await?;
    Ok(chain.into_iter().map(crate::hive::doc_id).collect())
}

/// Wait for the projection to cover the rosters as they are now, so that the listing a caller asks
/// for next shows what it was just told. Which rosters those are is written here too: the follower
/// may not have read them yet in a drawer that just admitted this node.
async fn projected(drawers: &KeylineDrawers, open: &OpenDrawer) -> Result<(), HostError> {
    let index = &drawers.index;
    let sources = roster_sources(open).await?;
    index
        .replace_roster_docs(open.drawer(), &sources)
        .await
        .map_err(repository)?;
    for source in sources {
        let heads = read_hydrated(&drawers.hive, &source, |doc| Ok(doc.get_heads()))
            .await
            .map_err(repository)?
            .ok_or_else(|| repository(format!("roster {source} is not readable")))?;
        index
            .settled_through(&drawers.hive, &source, &heads)
            .await
            .map_err(repository)?;
    }
    Ok(())
}

/// Add an item to a drawer, first sharing it when asked.
///
/// A grant signed by the seat of this same drawer commits with the entry. One signed by the seat of
/// another drawer is its own plan, because a membership batch has one signer: the entry follows, and
/// if it can't be written the caller learns that the item was shared but not added.
pub(in crate::keyline_drawers) async fn add_entry(
    drawers: &KeylineDrawers,
    actor: Uuid7,
    origin: Option<Uuid7>,
    caller: &DomainAuthority<HostScope>,
    params: AddEntry,
) -> Result<Added, HostError> {
    let command = Command {
        id: params.command.clone(),
        kind: Kind::AddEntry,
        actor,
        digest: crate::doc::pipeline::digest(&(
            "addEntry",
            origin,
            params.drawer,
            &params.item,
            &params.share,
        )),
    };
    let target = target(&params.item)?;
    let mut receipt = command.receipt(drawers).await?;
    let open = drawers.open_drawer(params.drawer).await?;
    if receipt.is_none() {
        require_curator(&open).await?;
        drawers.require_may_add(caller, &open, &params).await?;
        let device = open.acting().device;
        let (share, grant) = match &params.share {
            Share::None(_) => (None, None),
            Share::Grant(share) => {
                let (id, grant) =
                    grant(drawers, &open, &params.item, share.level, share.from).await?;
                (Some(id), grant)
            }
            Share::Unknown(_) => return Err(EntryError::Invalid.into()),
        };
        let sources = roster_sources(&open).await?;
        let edits = || listing_edits(drawers, device, &sources, &target.key).boxed();
        let done = command.record(
            target.doc.clone(),
            Detail::AddEntry {
                share: share.clone(),
            },
        );
        let (elsewhere, grant) = match grant {
            Some(grant) if grant.by != device => (Some(grant), None),
            grant => (None, grant),
        };
        if let Some(grant) = elsewhere {
            let mut plan = Plan::<_, SqlError>::new(&drawers.hive);
            plan.memberships(grant.by, grant.batch);
            drawers.hive.write_docs(plan).await.map_err(refused)?;
        }
        let shared = share.filter(|_| grant.is_none());
        if let Err(error) = commit(drawers, device, grant.as_ref(), edits, done).await {
            // The grant stands, from this call or from an earlier attempt.
            let Some(share) = shared else {
                return Err(error);
            };
            tracing::warn!(%error, %share, "an item is shared but was not added");
            return Err(EntryError::SharedButNotAdded { share }.into());
        }
        receipt = command.receipt(drawers).await?;
    }
    let Some(Detail::AddEntry { share }) = receipt else {
        unreachable!("a committed add left its receipt");
    };
    projected(drawers, &open).await?;
    let added_by = drawers
        .index
        .listing_detail(params.drawer, &target.key)
        .await
        .map_err(repository)?
        .and_then(|(_, added_by)| added_by);
    let entry = drawers
        .entries_of(&open, caller, vec![(params.item, added_by)])
        .await?
        .pop()
        .expect("one item is one entry");
    Ok(Added { entry, share })
}

/// Remove an item from a drawer by writing a fresh removal on its root roster. An add that has not
/// seen the removal can't undo it. Nobody's access changes.
pub(in crate::keyline_drawers) async fn remove_entry(
    drawers: &KeylineDrawers,
    actor: Uuid7,
    origin: Option<Uuid7>,
    params: RemoveEntry,
) -> Result<Removed, HostError> {
    let command = Command {
        id: params.command,
        kind: Kind::RemoveEntry,
        actor,
        digest: crate::doc::pipeline::digest(&("removeEntry", origin, params.drawer, &params.item)),
    };
    let target = target(&params.item)?;
    let mut receipt = command.receipt(drawers).await?;
    let open = drawers.open_drawer(params.drawer).await?;
    if receipt.is_none() {
        require_curator(&open).await?;
        let device = open.acting().device;
        let sources = roster_sources(&open).await?;
        let listed = futures::stream::iter(&sources)
            .then(|source| signed::read_value(&drawers.hive, source, target.key.clone()))
            .try_any(|value| futures::future::ready(value.as_ref().is_some_and(is_listed)))
            .await
            .map_err(repository)?;
        if !listed {
            return Err(HostError::NotListed(target.doc));
        }
        // Everyone in the drawer reads through its own node, so this is the access the drawer
        // leaves its members, whoever is asking.
        let power = match drawers.node_of_item(&params.item).await? {
            Some(node) => drawers.hive.standing(node, &[open.node()]).await[0],
            None => None,
        };
        let id = uuid::Uuid::now_v7().to_string();
        let at = jiff::Timestamp::now();
        let edits = || {
            let id = id.clone();
            signed::prepare_update(
                &drawers.hive,
                device,
                &sources[0],
                target.key.clone(),
                move |value| Ok(Some(remove(value, &id, at))),
            )
            .map(|edit| Ok(edit.map_err(repository)?.into_iter().collect()))
            .boxed()
        };
        let done = command.record(
            target.doc.clone(),
            Detail::RemoveEntry {
                drawer_still_has: can_of_power(power),
            },
        );
        commit(drawers, device, None, edits, done).await?;
        receipt = command.receipt(drawers).await?;
    }
    let Some(Detail::RemoveEntry { drawer_still_has }) = receipt else {
        unreachable!("a committed removal left its receipt");
    };
    projected(drawers, &open).await?;
    Ok(Removed { drawer_still_has })
}

/// No roster changes with a grant or a withdrawal.
fn no_edits<'a>() -> BoxFuture<'a, Result<Vec<RosterEdit>, HostError>> {
    futures::future::ready(Ok(Vec::new())).boxed()
}

/// Give a member of the drawer `from` access to a document, without listing it anywhere.
pub(in crate::keyline_drawers) async fn share_doc(
    drawers: &KeylineDrawers,
    actor: Uuid7,
    origin: Option<Uuid7>,
    caller: &DomainAuthority<HostScope>,
    params: ShareDoc,
) -> Result<Shared, HostError> {
    let command = Command {
        id: params.command,
        kind: Kind::ShareDoc,
        actor,
        digest: crate::doc::pipeline::digest(&(
            "shareDoc",
            origin,
            &params.doc,
            params.with,
            params.level,
            params.from,
        )),
    };
    let document = crate::hive::document_id(&params.doc).map_err(|_| EntryError::Invalid)?;
    let mut receipt = command.receipt(drawers).await?;
    if receipt.is_none() {
        let seat = drawers.open_drawer(params.from).await?;
        drawers
            .require_may_share(caller, params.from, document, &params.doc, params.level)
            .await?;
        let power = power_of(params.level);
        require_held(drawers, &seat, document.into(), power).await?;
        let MemberId(member) = params.with;
        // A relay carries what it can't read, so nothing is shared with one.
        if matches!(
            seat.member_standing(member).await?,
            MemberStanding::None | MemberStanding::Relay
        ) {
            return Err(DrawerError::NotAMember(params.with).into());
        }
        let made = Made {
            from: params.from,
            audience: Identifier::from_bytes(member.0).expect("a member is a valid key"),
            resource: document.into(),
        };
        let signed = unsigned(drawers, &seat, &made, power).await;
        let done = command.record(params.doc, Detail::ShareDoc { share: made.id() });
        commit(
            drawers,
            seat.acting().device,
            signed.as_ref(),
            no_edits,
            done,
        )
        .await?;
        receipt = command.receipt(drawers).await?;
    }
    let Some(Detail::ShareDoc { share }) = receipt else {
        unreachable!("a committed share left its receipt");
    };
    Ok(Shared { share })
}

/// Withdraw the grant `made`, which is what `params.share` names.
pub(in crate::keyline_drawers) async fn unshare(
    drawers: &KeylineDrawers,
    actor: Uuid7,
    origin: Option<Uuid7>,
    params: Unshare,
    made: Made,
) -> Result<(), HostError> {
    let command = Command {
        id: params.command,
        kind: Kind::Unshare,
        actor,
        digest: crate::doc::pipeline::digest(&("unshare", origin, &params.share)),
    };
    if command.receipt(drawers).await?.is_some() {
        return Ok(());
    }
    let seat = drawers.open_drawer(made.from).await?;
    if !drawers.is_shareable(&seat, &made).await? {
        return Err(HostError::UnknownShare(params.share));
    }
    let by = seat.acting().device;
    let edges = made.edges(drawers, by).await;
    if edges.is_empty() {
        return Err(HostError::UnknownShare(params.share));
    }
    // An edge conveys nothing once it is withdrawn, and also while its issuer has no standing. The
    // second kind comes back with the standing, so it is not reported as withdrawn: the seat can't
    // sign now and the plan is refused.
    let subject = made.subject();
    let standing = drawers.hive.standing(subject, &[by.into()]).await[0];
    let signed =
        (standing.is_none() || edges.iter().any(|edge| edge.conveys.is_some())).then(|| {
            let mut batch = MembershipBatch::new();
            batch.revoke(made.audience, made.resource, false);
            Signed { by, batch }
        });
    let done = command.record(DocId::new(subject.to_bytes()), Detail::Unshare);
    commit(drawers, by, signed.as_ref(), no_edits, done).await?;
    // Another request may have taken the command id while this one was being signed.
    command.receipt(drawers).await?;
    Ok(())
}
