//! The entries stated by one roster source. A signed slot is not evidence that
//! a drawer selected this source, nor that anyone has access to the target.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::DrawerChildEntry;
use big_cabinet_core::drawer::DrawerDocEntry;
use big_cabinet_core::drawer::DrawerRosterShard;
use serde::Deserialize;
use serde_json::Value;
use utils_rs::prelude::Res;

use super::DatumSetStore;
use super::queries;

pub(super) const TAGS: [&str; 3] = [
    DrawerDocEntry::ID,
    DrawerChildEntry::ID,
    DrawerRosterShard::ID,
];

/// What one source's entry datum currently states for a target. Inclusion and removal are stored
/// independently so a removal-only stub on one shard and an inclusion on another merge cleanly.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RosterEntry {
    pub listed: bool,
    pub removed: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RosterValue {
    Entry(RosterEntry),
    Shard,
}

fn entry_value(listed: bool, removed: bool) -> Option<RosterValue> {
    (listed || removed).then_some(RosterValue::Entry(RosterEntry { listed, removed }))
}

/// An absent, undecodable or unverified value retracts what the slot used to
/// say. The raw datum still lives in the frontier, including unknown vocabulary.
pub(super) fn value(key: &DatumKey, raw: &Value) -> Option<RosterValue> {
    match key.tag().as_str() {
        DrawerDocEntry::ID => DrawerDocEntry::deserialize(raw)
            .ok()
            .and_then(|entry| entry_value(entry.is_listed(), entry.is_removed())),
        DrawerChildEntry::ID => DrawerChildEntry::deserialize(raw)
            .ok()
            .and_then(|entry| entry_value(entry.is_listed(), entry.is_removed())),
        DrawerRosterShard::ID => DrawerRosterShard::deserialize(raw)
            .ok()
            .filter(|shard| shard.empty != Some(false))
            .map(|_| RosterValue::Shard),
        _ => None,
    }
}

pub(super) async fn write(
    db: &impl crate::sqlite_rs_alias::Executor,
    source: &str,
    key: &DatumKey,
    projected: Option<RosterValue>,
) -> Res<()> {
    let tag = key.tag().as_str();
    debug_assert!(TAGS.contains(&tag));
    let Ok(slot) = std::str::from_utf8(key.slot_bytes()) else {
        return Ok(());
    };
    let Ok(target) = slot.parse::<DocId>() else {
        return Ok(());
    };
    // A second spelling must never overwrite (or delete) the canonical slot.
    if target.to_string() != slot {
        return Ok(());
    }
    if tag == DrawerRosterShard::ID {
        match projected {
            Some(RosterValue::Shard) => {
                queries::put_roster_shard(db, source.to_owned(), slot.to_owned()).await?;
            }
            None => {
                queries::delete_roster_shard(db, source.to_owned(), slot.to_owned()).await?;
            }
            Some(RosterValue::Entry(_)) => {}
        }
        return Ok(());
    }
    match projected {
        Some(RosterValue::Entry(entry)) => {
            queries::put_roster_entry(
                db,
                source.to_owned(),
                tag.to_owned(),
                slot.to_owned(),
                i64::from(entry.listed),
                i64::from(entry.removed),
            )
            .await?;
        }
        None => {
            queries::delete_roster_entry(db, source.to_owned(), tag.to_owned(), slot.to_owned())
                .await?;
        }
        Some(RosterValue::Shard) => {}
    }
    Ok(())
}

impl DatumSetStore {
    /// Verified entry states by slot in a single source document. A target is in the drawer only
    /// when some selected source states `listed` and no selected source states `removed`; what the
    /// caller may do with the target is live authority, never this projection.
    pub async fn roster_entries(&self, source: &DocId) -> Res<BTreeMap<DatumKey, RosterEntry>> {
        queries::roster_entries(&self.sql, source.to_string())
            .await?
            .into_iter()
            .map(|row| {
                Ok((
                    DatumKey::from_text(row.datum_tag, row.target)?,
                    RosterEntry {
                        listed: row.listed != 0,
                        removed: row.removed != 0,
                    },
                ))
            })
            .collect()
    }

    /// Verified `drawer.rosterShard/<docId>` link targets from a single source document.
    /// These links are projected facts only; callers must still verify each shard's
    /// Keyline grants, depth bound, and cycle freedom.
    pub async fn roster_shards(&self, source: &DocId) -> Res<BTreeSet<DocId>> {
        queries::roster_shards(&self.sql, source.to_string())
            .await?
            .into_iter()
            .map(|target| Ok(target.parse()?))
            .collect()
    }
}
