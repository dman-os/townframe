//! The collection listing's snapshot read: the drawer's verified roster projection joined with live
//! authority into an [`EntryPage`]. A read of committed state, not a certificate walk.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::convert::Infallible;
use std::sync::Arc;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::dmeta::Uuid7;
use big_cabinet_core::drawer::AddEntry;
use big_cabinet_core::drawer::Added;
use big_cabinet_core::drawer::Can;
use big_cabinet_core::drawer::Change;
use big_cabinet_core::drawer::CreateDoc;
use big_cabinet_core::drawer::Created;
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
use big_cabinet_core::drawer::RemoveEntry;
use big_cabinet_core::drawer::Removed;
use big_cabinet_core::drawer::Share;
use big_cabinet_core::drawer::ShareId;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::RoleKind;
use big_cabinet_core::drawer::service::HostScope;
use big_cabinet_core::drawer::views::EntryKind;
use big_hive::MembershipBatch;
use big_hive::Plan;
use big_hive::Principal;
use big_sync_core::revisioned_store::RevisionedStore;
use keyhive_core::principal::group::id::GroupId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::HostError;
use super::KeylineDrawers;
use crate::authority::DomainAuthority;
use crate::doc::commands::Detail as CommandDetail;
use crate::doc::commands::Kind as CommandKind;
use crate::doc::commands::State as CommandState;
use crate::doc::gate::Gate;
use crate::doc::gate::Verdict;
use crate::doc::pipeline::Codec;
use crate::hive::Founding;
use crate::keyline_drawers::access::access_of;
use crate::keyline_drawers::invites::doc_ops::read_hydrated;
use crate::keyline_drawers::members::DrawerError;
use crate::keyline_drawers::members::OpenDrawer;
use crate::keyline_drawers::signed;

/// The default page size of a snapshot listing, as the docs poll uses (`doc/observe.rs`).
const DEFAULT_ENTRY_PAGE: u32 = 256;

/// A drawer access level as the collection listing reports it: Edit and Admin both let the caller
/// edit, Read lets it read, and Relay grants nothing it can act on.
fn can_of_access(access: DrawerAccess) -> Can {
    match access {
        DrawerAccess::Admin | DrawerAccess::Write => Can::Edit,
        DrawerAccess::Read => Can::Read,
        DrawerAccess::Relay => Can::None,
    }
}

/// The live per-doc standing of the acting individual as the collection listing reports it.
fn can_of_power(power: Option<Power>) -> Can {
    match power {
        Some(Power::Admin | Power::Edit) => Can::Edit,
        Some(Power::Read) => Can::Read,
        Some(Power::Relay) | None => Can::None,
    }
}

/// A projection/frontier read failure is a repository error, as the discovery follow reports it.
fn repository(err: impl std::fmt::Display) -> HostError {
    big_cabinet_core::doc::DocsError::Repository(err.to_string()).into()
}

impl KeylineDrawers {
    /// A snapshot of the drawer's collection listing: every target its verified roster sources state,
    /// as [`Change::Put`] entries ordered by target ascending and paged by `limit`. `youCan` and
    /// `origin` are computed from live authority, never from the stored `access` (that is only the
    /// level the datum requests). A target several shards state is one entry.
    ///
    /// This is a SNAPSHOT read: `after` and `hold_ms` are accepted but ignored for now — incremental
    /// delta delivery, holding and resume-no-redeliver land with the drawer-scoped roster cursor
    /// (Task 2b), so any call returns the current listing from the start. `through` is the datum-set
    /// frontier's current committed revision (the cursor `PollDatums` reads), `caught_up` is always
    /// true, and `complete` says the returned page covers the whole listing. It reads the committed
    /// projection and live authority only; it does not drive the certificate walk (`catch_up`).
    pub async fn list_entries(
        &self,
        drawer: DrawerId,
        caller: &DomainAuthority<HostScope>,
        _after: u64,
        limit: u32,
        _hold_ms: u32,
    ) -> Result<EntryPage, HostError> {
        let open = self.open_drawer(drawer).await?;
        let index = self.listing.datum_set();
        let sources = index.roster_docs(drawer).await.map_err(repository)?;

        // Union the verified sources, deduping by target. The BTreeMap keeps targets sorted ascending.
        // An editorial removal occurrence in any selected source removes its target from the drawer,
        // so the union of the removals subtracts from the union of the statements.
        let mut targets: std::collections::BTreeMap<DocId, Item> =
            std::collections::BTreeMap::new();
        let mut removed: std::collections::BTreeSet<DocId> = std::collections::BTreeSet::new();
        for source in sources {
            for (key, state) in index.roster_entries(&source).await.map_err(repository)? {
                let Ok(slot) = std::str::from_utf8(key.slot_bytes()) else {
                    continue;
                };
                let Ok(target) = slot.parse::<DocId>() else {
                    continue;
                };
                if state.removed {
                    removed.insert(target.clone());
                }
                if !state.listed {
                    continue;
                }
                let item = match key.tag().as_str() {
                    DrawerDocEntry::ID => Item::doc(target.clone()),
                    DrawerChildEntry::ID => {
                        let Ok(bytes) = target.to_bytes32() else {
                            continue;
                        };
                        Item::drawer(DrawerId::new(GroupKey(bytes)))
                    }
                    _ => continue,
                };
                targets.entry(target).or_insert(item);
            }
        }
        targets.retain(|target, _| !removed.contains(target));

        // One batched delegations read answers `origin` for every target: a live self-issued Edit
        // root into this drawer makes the item Owned (the listing's verdict model), else Shared.
        let drawer_node =
            Identifier::from_bytes(drawer.node().0).expect("a drawer key is a valid key");
        let ordered: Vec<(&DocId, &Item)> = targets.iter().collect();
        let ids: Vec<Option<Identifier>> = ordered
            .iter()
            .map(|(target, _)| crate::hive::document_id(target).ok().map(Identifier::from))
            .collect();
        let valid: Vec<Identifier> = ids.iter().filter_map(|id| *id).collect();
        let about = self.hive.delegations_about(&valid).await;

        // `youCan` from live authority. A scoped caller is attenuated to its grant's standing in the
        // drawer (uniform across entries); the operator/identity acts as the realm device, so each
        // entry reports that device's live per-doc standing, batched into one read.
        let mut can_by_id: std::collections::BTreeMap<Identifier, Can> =
            std::collections::BTreeMap::new();
        match caller {
            DomainAuthority::Scoped(scope) => {
                let asked = if scope.drawer_steward {
                    Some(DrawerAccess::Admin)
                } else {
                    scope.drawers.get(&drawer).copied()
                };
                let held = self.standing_in(drawer).await?.and_then(access_of);
                let can = match (asked, held) {
                    (Some(asked), Some(held)) => can_of_access(held.min(asked)),
                    _ => Can::None,
                };
                for id in &valid {
                    can_by_id.insert(*id, can);
                }
            }
            DomainAuthority::Operator | DomainAuthority::Identity(_) => {
                let device = Identifier::from(open.acting().device);
                let asks: Vec<(Identifier, Identifier)> =
                    valid.iter().map(|id| (device, *id)).collect();
                for (id, power) in valid.iter().zip(self.hive.standing_over(&asks).await) {
                    can_by_id.insert(*id, can_of_power(power));
                }
            }
        }

        let entries: Vec<Entry> = ordered
            .iter()
            .zip(ids.iter().copied())
            .map(|((_, item), id)| {
                let origin = match id {
                    Some(id)
                        if about.get(&id).is_some_and(|edges| {
                            edges.iter().any(|edge| {
                                edge.issuer == id
                                    && edge.audience == drawer_node
                                    && edge.conveys >= Some(Power::Edit)
                            })
                        }) =>
                    {
                        EntryKind::Owned
                    }
                    _ => EntryKind::Shared,
                };
                Entry {
                    item: (*item).clone(),
                    you_can: id
                        .and_then(|id| can_by_id.get(&id).copied())
                        .unwrap_or(Can::None),
                    origin,
                    added_by: None,
                }
            })
            .collect();

        // Page over the sorted targets. `limit = 0` asks for the default page size. The interim
        // snapshot always starts at the first target; advancing the cursor is Task 2b.
        let total = entries.len();
        let page_size = if limit == 0 {
            DEFAULT_ENTRY_PAGE
        } else {
            limit
        };
        let changes: Vec<Change> = entries
            .into_iter()
            .take(usize::try_from(page_size).expect("a page size fits usize"))
            .map(Change::put)
            .collect();
        let complete = changes.len() == total;
        let through = index.latest_revision().await.map_err(repository)?;
        Ok(EntryPage {
            changes,
            through,
            caught_up: true,
            complete,
        })
    }
}

/// Resolve an [`Item`] to its canonical roster datum key, doc-id spelling, and Keyline id.
/// Refuses unknown union members because a write must act on the item.
fn item_target(item: &Item) -> Result<(DatumKey, DocId, Identifier), EntryError> {
    match item {
        Item::Doc(doc_item) => {
            let document =
                crate::hive::document_id(&doc_item.doc).map_err(|_| EntryError::Invalid)?;
            let key = DatumKey::from_text(DrawerDocEntry::ID, doc_item.doc.to_string())
                .map_err(|_| EntryError::Invalid)?;
            Ok((key, doc_item.doc.clone(), Identifier::from(document)))
        }
        Item::Drawer(drawer_item) => {
            let target = DocId::new(drawer_item.drawer.node().0);
            let key = DatumKey::from_text(DrawerChildEntry::ID, target.to_string())
                .map_err(|_| EntryError::Invalid)?;
            let id = Identifier::from_bytes(drawer_item.drawer.node().0)
                .map_err(|_| EntryError::Invalid)?;
            Ok((key, target, id))
        }
        Item::Unknown(_) => Err(EntryError::Invalid),
    }
}

fn power_of_level(level: Level) -> Power {
    match level {
        Level::Read => Power::Read,
        Level::Edit => Power::Edit,
    }
}

fn level_str(level: Level) -> &'static str {
    match level {
        Level::Read => "read",
        Level::Edit => "edit",
    }
}

fn standing_covers(standing: Option<Power>, level: Level) -> bool {
    matches!(
        (standing, level),
        (Some(Power::Admin | Power::Edit), _) | (Some(Power::Read), Level::Read)
    )
}

fn entry_json(
    tag: &str,
    listed: bool,
    removals: BTreeMap<String, jiff::Timestamp>,
) -> serde_json::Value {
    let empty = listed.then_some(true);
    match tag {
        DrawerDocEntry::ID => serde_json::to_value(DrawerDocEntry {
            empty,
            removals,
            extra: Default::default(),
        })
        .expect("drawer doc entry serializes"),
        DrawerChildEntry::ID => serde_json::to_value(DrawerChildEntry {
            empty,
            removals,
            extra: Default::default(),
        })
        .expect("drawer child entry serializes"),
        _ => unreachable!("only doc and child roster tags"),
    }
}

/// Read the currently accepted `(listed, removals)` state for `key` on `source` directly from
/// the Automerge document so a write sees removals even before `datum_set` finishes settling.
async fn read_entry_state(
    drawers: &KeylineDrawers,
    source: &DocId,
    key: &DatumKey,
) -> Result<(bool, BTreeMap<String, jiff::Timestamp>), HostError> {
    let schema = crate::schema::SchemaRepo::open([])
        .expect("core schemas are valid")
        .resolve_for_read(key.tag().as_str())
        .expect("roster tags are core schemas");
    let key_text = key.to_string();
    let key_clone = key.clone();
    let raw = read_hydrated(&drawers.hive, source, move |doc| {
        let heads = doc.get_heads();
        let gate = Gate::new(doc, &heads);
        let Verdict::Accepted { native, .. } = gate.verify(&key_clone) else {
            return Ok(None);
        };
        if native.is_none() {
            return Ok(None);
        }
        let Some((_, map)) = automerge::ReadDoc::get(doc, automerge::ROOT, "datums")
            .map_err(|err| err.to_string())?
        else {
            return Ok(None);
        };
        let value = big_cabinet_core::datum::hydrate_value(
            doc,
            &map,
            key_text.as_str().into(),
            schema.compiled(),
        )
        .map_err(|err| err.to_string())?;
        Ok(Some(value))
    })
    .await
    .map_err(repository)?;
    let Some(Some(value)) = raw else {
        return Ok((false, BTreeMap::new()));
    };
    match key.tag().as_str() {
        DrawerDocEntry::ID => Ok(serde_json::from_value::<DrawerDocEntry>(value)
            .map(|entry| (entry.is_listed(), entry.removals))
            .unwrap_or((false, BTreeMap::new()))),
        DrawerChildEntry::ID => Ok(serde_json::from_value::<DrawerChildEntry>(value)
            .map(|entry| (entry.is_listed(), entry.removals))
            .unwrap_or((false, BTreeMap::new()))),
        _ => Ok((false, BTreeMap::new())),
    }
}

fn require_curator_entry(error: HostError) -> HostError {
    match error {
        HostError::Drawer(DrawerError::Denied { .. }) => EntryError::Denied {
            action: DenyAction::Curate,
        }
        .into(),
        other => other,
    }
}

async fn entry_view(
    drawers: &KeylineDrawers,
    drawer: DrawerId,
    item: Item,
    target_id: Identifier,
    caller: &DomainAuthority<HostScope>,
    device: IndividualId,
) -> Result<Entry, HostError> {
    let drawer_node = Identifier::from_bytes(drawer.node().0).expect("a drawer key is a valid key");
    let about = drawers.hive.delegations_about(&[target_id]).await;
    let origin = if about.get(&target_id).is_some_and(|edges| {
        edges.iter().any(|edge| {
            edge.issuer == target_id
                && edge.audience == drawer_node
                && edge.conveys >= Some(Power::Edit)
        })
    }) {
        EntryKind::Owned
    } else {
        EntryKind::Shared
    };
    let you_can = match caller {
        DomainAuthority::Scoped(scope) => {
            let asked = if scope.drawer_steward {
                Some(DrawerAccess::Admin)
            } else {
                scope.drawers.get(&drawer).copied()
            };
            let held = drawers.standing_in(drawer).await?.and_then(access_of);
            match (asked, held) {
                (Some(asked), Some(held)) => can_of_access(held.min(asked)),
                _ => Can::None,
            }
        }
        DomainAuthority::Operator | DomainAuthority::Identity(_) => {
            let power = drawers
                .hive
                .standing_over(&[(Identifier::from(device), target_id)])
                .await[0];
            can_of_power(power)
        }
    };
    Ok(Entry {
        item,
        you_can,
        origin,
        added_by: None,
    })
}

fn prepare_grant_batch(
    through_open: &OpenDrawer,
    item: &Item,
    level: Level,
) -> Result<MembershipBatch, HostError> {
    let mut batch = MembershipBatch::new();
    let power = power_of_level(level);
    match item {
        Item::Doc(doc_item) => {
            let shared = through_open.role_node(RoleKind::Shared)?;
            let document =
                crate::hive::document_id(&doc_item.doc).map_err(|_| EntryError::Invalid)?;
            batch.add(
                Identifier::from_bytes(shared.0).expect("valid Shared key"),
                document,
                power,
            );
        }
        Item::Drawer(child_item) => {
            batch.add(
                Identifier::from_bytes(through_open.reference().drawer.node().0)
                    .expect("valid drawer key"),
                GroupId::from(
                    Identifier::from_bytes(child_item.drawer.node().0).expect("valid child key"),
                ),
                power,
            );
        }
        Item::Unknown(_) => return Err(EntryError::Invalid.into()),
    }
    Ok(batch)
}

enum PreparedShare {
    None,
    SameDrawer {
        share: ShareId,
        batch: MembershipBatch,
    },
    CrossDrawer {
        share: ShareId,
        through: Box<OpenDrawer>,
        batch: MembershipBatch,
    },
}

async fn prepare_share(
    drawers: &KeylineDrawers,
    open: &OpenDrawer,
    item: &Item,
    target_doc: &DocId,
    target_id: Identifier,
    share: &Share,
) -> Result<PreparedShare, HostError> {
    let drawer = open.reference().drawer;
    let device = open.acting().device;
    let (level, through) = match share {
        Share::None(_) => return Ok(PreparedShare::None),
        Share::Grant(grant) => (grant.level, grant.through),
        Share::Unknown(_) => return Err(EntryError::Invalid.into()),
    };
    let minted = ShareId::try_from(format!(
        "{}:{}:{}",
        through.node(),
        target_doc,
        level_str(level)
    ))?;
    if through == drawer {
        let standing = drawers.hive.standing(target_id, &[device.into()]).await[0];
        if !standing_covers(standing, level) {
            return Err(EntryError::Denied {
                action: DenyAction::Share,
            }
            .into());
        }
        return Ok(PreparedShare::SameDrawer {
            share: minted,
            batch: prepare_grant_batch(open, item, level)?,
        });
    }
    let through_open = drawers.open_drawer(through).await?;
    let through_device = through_open.acting().device;
    let standing = drawers
        .hive
        .standing(target_id, &[through_device.into()])
        .await[0];
    if !standing_covers(standing, level) {
        return Err(EntryError::Denied {
            action: DenyAction::Share,
        }
        .into());
    }
    let batch = prepare_grant_batch(&through_open, item, level)?;
    Ok(PreparedShare::CrossDrawer {
        share: minted,
        through: Box::new(through_open),
        batch,
    })
}

async fn commit_roster_add(
    drawers: &KeylineDrawers,
    device: IndividualId,
    sources: &[keyhive_core::principal::document::id::DocumentId],
    key: &DatumKey,
    same_drawer_batch: Option<MembershipBatch>,
) -> Result<(), HostError> {
    let root_id = crate::hive::doc_id(sources[0]);
    let mut plan = Plan::<_, Infallible>::new(&drawers.hive);
    let mut any_edit = false;
    if let Some(batch) = same_drawer_batch {
        plan.memberships(device, batch);
        any_edit = true;
    }
    let root_value = entry_json(key.tag().as_str(), true, BTreeMap::new());
    if let Some((handle, edit)) = signed::prepare_as::<Infallible>(
        &drawers.hive,
        device,
        device,
        &root_id,
        vec![(key.clone(), root_value)],
        BTreeSet::new(),
    )
    .await
    .map_err(repository)?
    {
        plan.edit(&handle, device, edit);
        any_edit = true;
    }
    for source in sources.iter().skip(1) {
        let source_id = crate::hive::doc_id(*source);
        let (listed, removals) = read_entry_state(drawers, &source_id, key).await?;
        if removals.is_empty() {
            continue;
        }
        let cleared = entry_json(key.tag().as_str(), listed, BTreeMap::new());
        if let Some((handle, edit)) = signed::prepare_as::<Infallible>(
            &drawers.hive,
            device,
            device,
            &source_id,
            vec![(key.clone(), cleared)],
            BTreeSet::new(),
        )
        .await
        .map_err(repository)?
        {
            plan.edit(&handle, device, edit);
            any_edit = true;
        }
    }
    if any_edit {
        drawers
            .hive
            .write_docs(plan)
            .await
            .map_err(HostError::Proxy)?;
    }
    Ok(())
}

/// Add an item to a drawer's Automerge roster, optionally granting access in the same single-signer
/// plan when `share.through == drawer` or in two durable steps across drawers (`SharedButNotAdded`).
pub(in crate::keyline_drawers) async fn add_entry(
    drawers: &KeylineDrawers,
    actor: Uuid7,
    origin: Option<Uuid7>,
    caller: &DomainAuthority<HostScope>,
    params: AddEntry,
) -> Result<Added, HostError> {
    let digest = crate::doc::pipeline::digest(&(
        "addEntry",
        actor,
        origin,
        params.drawer,
        serde_json::to_string(&params.item).map_err(|_| EntryError::Invalid)?,
        serde_json::to_string(&params.share).map_err(|_| EntryError::Invalid)?,
    ));
    if let Some(row) = drawers.commands.get(&params.command).await? {
        if row.kind != CommandKind::AddEntry || row.actor != actor || row.digest != digest {
            return Err(EntryError::CommandReused {
                command: params.command,
            }
            .into());
        }
        if row.state != CommandState::Done {
            return Err(EntryError::CommandInFlight {
                command: params.command,
            }
            .into());
        }
        let Some(CommandDetail::AddEntry {
            share, entry_json, ..
        }) = row.detail
        else {
            unreachable!("addEntry rows carry AddEntry detail");
        };
        let entry: Entry = serde_json::from_str(&entry_json).map_err(repository)?;
        return Ok(Added { entry, share });
    }

    let (key, target_doc, target_id) = item_target(&params.item)?;
    let open = drawers.open_drawer(params.drawer).await?;
    open.require_curator()
        .await
        .map_err(require_curator_entry)?;
    let device = open.acting().device;
    let sources = open.verified_roster_chain().await?;
    let prepared = prepare_share(
        drawers,
        &open,
        &params.item,
        &target_doc,
        target_id,
        &params.share,
    )
    .await?;
    let (share_id, same_drawer_batch, cross_drawer_grant) = match prepared {
        PreparedShare::None => (None, None, None),
        PreparedShare::SameDrawer { share, batch } => (Some(share), Some(batch), None),
        PreparedShare::CrossDrawer {
            share,
            through,
            batch,
        } => (Some(share), None, Some((through, batch))),
    };

    drawers
        .commands
        .begin(
            &params.command,
            CommandKind::AddEntry,
            digest,
            actor,
            Some(&target_doc),
            None,
            Some(&CommandDetail::AddEntry {
                drawer: params.drawer,
                share: share_id.clone(),
                entry_json: String::new(),
            }),
        )
        .await?;

    let grant_landed = if let Some((through_open, batch)) = cross_drawer_grant {
        let through_device = through_open.acting().device;
        if let Err(err) = through_open.commit(through_device, batch).await {
            drawers.commands.discard(&params.command).await?;
            return Err(err.into());
        }
        true
    } else {
        false
    };

    if let Err(err) = commit_roster_add(drawers, device, &sources, &key, same_drawer_batch).await {
        drawers.commands.discard(&params.command).await?;
        if grant_landed && let Some(share) = share_id {
            return Err(EntryError::SharedButNotAdded { share }.into());
        }
        return Err(err);
    }

    let entry = entry_view(
        drawers,
        params.drawer,
        params.item,
        target_id,
        caller,
        device,
    )
    .await?;
    let entry_text = serde_json::to_string(&entry).map_err(repository)?;
    drawers.commands.discard(&params.command).await?;
    drawers
        .commands
        .begin(
            &params.command,
            CommandKind::AddEntry,
            digest,
            actor,
            Some(&target_doc),
            None,
            Some(&CommandDetail::AddEntry {
                drawer: params.drawer,
                share: share_id.clone(),
                entry_json: entry_text,
            }),
        )
        .await?;
    drawers
        .commands
        .advance(&params.command, CommandState::Done, &[])
        .await?;

    Ok(Added {
        entry,
        share: share_id,
    })
}

/// Remove an item from a drawer's Automerge roster by inserting a fresh `removals` key on the
/// root roster source. Never revokes Keyline access.
pub(in crate::keyline_drawers) async fn remove_entry(
    drawers: &KeylineDrawers,
    actor: Uuid7,
    origin: Option<Uuid7>,
    params: RemoveEntry,
) -> Result<Removed, HostError> {
    let digest = crate::doc::pipeline::digest(&(
        "removeEntry",
        actor,
        origin,
        params.drawer,
        serde_json::to_string(&params.item).map_err(|_| EntryError::Invalid)?,
    ));
    if let Some(row) = drawers.commands.get(&params.command).await? {
        if row.kind != CommandKind::RemoveEntry || row.actor != actor || row.digest != digest {
            return Err(EntryError::CommandReused {
                command: params.command,
            }
            .into());
        }
        if row.state != CommandState::Done {
            return Err(EntryError::CommandInFlight {
                command: params.command,
            }
            .into());
        }
        let Some(CommandDetail::RemoveEntry {
            drawer_still_has, ..
        }) = row.detail
        else {
            unreachable!("removeEntry rows carry RemoveEntry detail");
        };
        return Ok(Removed { drawer_still_has });
    }

    let (key, target_doc, target_id) = item_target(&params.item)?;
    let open = drawers.open_drawer(params.drawer).await?;
    open.require_curator()
        .await
        .map_err(require_curator_entry)?;
    let device = open.acting().device;
    let root_id = crate::hive::doc_id(open.verified_roster_source().await?);

    let (listed, mut removals) = read_entry_state(drawers, &root_id, &key).await?;
    removals.insert(uuid::Uuid::now_v7().to_string(), jiff::Timestamp::now());
    let value = entry_json(key.tag().as_str(), listed, removals);

    let power = drawers
        .hive
        .standing_over(&[(Identifier::from(device), target_id)])
        .await[0];
    let drawer_still_has = can_of_power(power);

    drawers
        .commands
        .begin(
            &params.command,
            CommandKind::RemoveEntry,
            digest,
            actor,
            Some(&target_doc),
            None,
            Some(&CommandDetail::RemoveEntry {
                drawer: params.drawer,
                drawer_still_has,
            }),
        )
        .await?;

    if let Err(err) = signed::edit(&drawers.hive, device, &root_id, vec![(key, value)])
        .await
        .map_err(repository)
    {
        drawers.commands.discard(&params.command).await?;
        return Err(err);
    }

    drawers
        .commands
        .advance(&params.command, CommandState::Done, &[])
        .await?;
    Ok(Removed { drawer_still_has })
}

/// Create a document owned by `drawer` and list it on the drawer's root roster source atomically
/// in a single `big_hive::Plan`.
pub(in crate::keyline_drawers) async fn create_doc(
    drawers: &KeylineDrawers,
    actor: Uuid7,
    origin: Option<Uuid7>,
    params: CreateDoc,
) -> Result<Created, HostError> {
    let digest = crate::doc::pipeline::digest(&(
        "createDrawerDoc",
        actor,
        origin,
        params.drawer,
        serde_json::to_string(&params.datums).map_err(|_| EntryError::Invalid)?,
    ));
    if let Some(row) = drawers.commands.get(&params.command).await? {
        if row.kind != CommandKind::CreateDrawerDoc || row.actor != actor || row.digest != digest {
            return Err(EntryError::CommandReused {
                command: params.command,
            }
            .into());
        }
        if row.state != CommandState::Done {
            return Err(EntryError::CommandInFlight {
                command: params.command,
            }
            .into());
        }
        let doc = row.document.expect("done createDrawerDoc names its doc");
        let heads = row
            .heads
            .into_iter()
            .map(|hash| big_cabinet_core::doc::ChangeHash(hash.0))
            .collect();
        return Ok(Created { doc, heads });
    }

    let open = drawers.open_drawer(params.drawer).await?;
    open.require_curator()
        .await
        .map_err(require_curator_entry)?;
    let device = open.acting().device;
    let root_id = crate::hive::doc_id(open.verified_roster_source().await?);
    let drawer_node =
        Identifier::from_bytes(params.drawer.node().0).expect("a drawer key is a valid key");

    let reservation = drawers.hive.reserve_doc();
    let doc = crate::hive::doc_id(reservation.id());
    let codec = Codec::new(Arc::clone(drawers.listing.datum_set().schemas()));
    let initial: Vec<(DatumKey, serde_json::Value)> = params.datums.into_iter().collect();
    let history = signed::stage_with_codec(&drawers.hive, &codec, device, &doc, initial)
        .await
        .map_err(repository)?;
    let heads: Vec<automerge::ChangeHash> = history.get_heads();

    drawers
        .commands
        .begin(
            &params.command,
            CommandKind::CreateDrawerDoc,
            digest,
            actor,
            Some(&doc),
            None,
            Some(&CommandDetail::CreateDrawerDoc {
                drawer: params.drawer,
            }),
        )
        .await?;

    let entry_key = DatumKey::from_text(DrawerDocEntry::ID, doc.to_string())
        .map_err(|_| EntryError::Invalid)?;
    let entry_val = entry_json(DrawerDocEntry::ID, true, BTreeMap::new());

    let commit_result: Result<(), HostError> = async {
        let mut plan = Plan::<_, Infallible>::new(&drawers.hive);
        plan.found(
            device,
            Founding::new()
                .rooted(vec![(Principal::Id(drawer_node), Power::Edit)])
                .with_history(history)
                .reserved(&reservation)
                .into_new_doc(),
        )
        .map_err(|err| repository(format!("{err:?}")))?;
        if let Some((handle, edit)) = signed::prepare_as::<Infallible>(
            &drawers.hive,
            device,
            device,
            &root_id,
            vec![(entry_key, entry_val)],
            BTreeSet::new(),
        )
        .await
        .map_err(repository)?
        {
            plan.edit(&handle, device, edit);
        }
        drawers
            .hive
            .write_docs(plan)
            .await
            .map_err(HostError::Proxy)?;
        Ok(())
    }
    .await;

    if let Err(err) = commit_result {
        drawers.commands.discard(&params.command).await?;
        return Err(err);
    }

    drawers
        .commands
        .advance(&params.command, CommandState::Done, &heads)
        .await?;
    Ok(Created {
        doc,
        heads: heads
            .into_iter()
            .map(|hash| big_cabinet_core::doc::ChangeHash(hash.0))
            .collect(),
    })
}
