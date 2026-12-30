//! The entries stated by one roster source. A signed slot is not evidence that
//! a drawer selected this source, nor that anyone has access to the target.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::DrawerAccess;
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

#[derive(Clone, Copy)]
pub(super) enum RosterValue {
    Entry(DrawerAccess),
    Shard,
}

/// An absent, undecodable or unverified value retracts what the slot used to
/// say. The raw datum still lives in the frontier, including unknown vocabulary.
pub(super) fn value(key: &DatumKey, raw: &Value) -> Option<RosterValue> {
    match key.tag().as_str() {
        DrawerDocEntry::ID => DrawerDocEntry::deserialize(raw)
            .ok()?
            .access
            .known()
            .map(RosterValue::Entry),
        DrawerChildEntry::ID => DrawerChildEntry::deserialize(raw)
            .ok()?
            .access
            .known()
            .map(RosterValue::Entry),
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
        Some(RosterValue::Entry(access)) => {
            queries::put_roster_entry(
                db,
                source.to_owned(),
                tag.to_owned(),
                slot.to_owned(),
                access.as_str().to_owned(),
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
    /// Verified entries by slot in a single source document. The access level
    /// is the one the datum requests, not the caller's effective authority.
    pub async fn roster_entries(&self, source: &DocId) -> Res<BTreeMap<DatumKey, DrawerAccess>> {
        queries::roster_entries(&self.sql, source.to_string())
            .await?
            .into_iter()
            .map(|row| {
                Ok((
                    DatumKey::from_text(row.datum_tag, row.target)?,
                    row.access.parse()?,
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
