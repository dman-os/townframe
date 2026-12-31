//! The collection listing's snapshot read: the drawer's verified roster projection joined with live
//! authority into an [`EntryPage`]. A read of committed state, not a certificate walk.

use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::Can;
use big_cabinet_core::drawer::Change;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::DrawerChildEntry;
use big_cabinet_core::drawer::DrawerDocEntry;
use big_cabinet_core::drawer::Entry;
use big_cabinet_core::drawer::EntryPage;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::Item;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::HostScope;
use big_cabinet_core::drawer::views::EntryKind;
use big_sync_core::revisioned_store::RevisionedStore;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::HostError;
use super::KeylineDrawers;
use crate::authority::DomainAuthority;
use crate::keyline_drawers::access::access_of;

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
        let sources = open.verified_roster_chain().await?;
        let index = self.listing.datum_set();

        // Union the verified sources, deduping by target. The BTreeMap keeps targets sorted ascending.
        // An editorial removal occurrence in any selected source removes its target from the drawer,
        // so the union of the removals subtracts from the union of the statements.
        let mut targets: std::collections::BTreeMap<DocId, Item> =
            std::collections::BTreeMap::new();
        let mut removed: std::collections::BTreeSet<DocId> = std::collections::BTreeSet::new();
        for source in sources {
            let source = crate::hive::doc_id(source);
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
