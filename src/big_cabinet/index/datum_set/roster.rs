//! The entries stated by one roster source. A signed slot is not evidence that
//! a drawer selected this source, nor that anyone has access to the target.

use std::collections::BTreeSet;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::DrawerChildEntry;
use big_cabinet_core::drawer::DrawerDocEntry;
use big_cabinet_core::drawer::DrawerEntryRemoval;
use big_cabinet_core::drawer::DrawerRosterShard;
use serde::Deserialize;
use serde_json::Value;
use utils_rs::prelude::Res;

use super::DatumSetStore;
use super::queries;

pub(super) const TAGS: [&str; 4] = [
    DrawerDocEntry::ID,
    DrawerChildEntry::ID,
    DrawerRosterShard::ID,
    DrawerEntryRemoval::ID,
];

#[derive(Clone, Copy)]
pub(super) enum RosterValue {
    Entry,
    Shard,
    Removal,
}

/// An absent, undecodable or unverified value retracts what the slot used to
/// say. The raw datum still lives in the frontier, including unknown vocabulary.
pub(super) fn value(key: &DatumKey, raw: &Value) -> Option<RosterValue> {
    match key.tag().as_str() {
        DrawerDocEntry::ID => DrawerDocEntry::deserialize(raw)
            .ok()
            .filter(|entry| entry.empty != Some(false))
            .map(|_| RosterValue::Entry),
        DrawerChildEntry::ID => DrawerChildEntry::deserialize(raw)
            .ok()
            .filter(|entry| entry.empty != Some(false))
            .map(|_| RosterValue::Entry),
        DrawerRosterShard::ID => DrawerRosterShard::deserialize(raw)
            .ok()
            .filter(|shard| shard.empty != Some(false))
            .map(|_| RosterValue::Shard),
        DrawerEntryRemoval::ID => DrawerEntryRemoval::deserialize(raw)
            .ok()
            .filter(|removal| removal.empty != Some(false))
            .map(|_| RosterValue::Removal),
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
    if tag == DrawerEntryRemoval::ID {
        // The slot is `<target>/<unique>`: the occurrence is identified by the whole slot, and the
        // target it removes by the first segment. A non-canonical target spelling is not a target
        // this build can match against stated entries, so it projects nothing.
        let Some((target_text, unique)) = slot.split_once('/') else {
            return Ok(());
        };
        if unique.is_empty() {
            return Ok(());
        }
        let Ok(target) = target_text.parse::<DocId>() else {
            return Ok(());
        };
        if target.to_string() != target_text {
            return Ok(());
        }
        match projected {
            Some(RosterValue::Removal) => {
                queries::put_roster_removal(
                    db,
                    source.to_owned(),
                    slot.to_owned(),
                    target_text.to_owned(),
                )
                .await?;
            }
            None => {
                queries::delete_roster_removal(db, source.to_owned(), slot.to_owned()).await?;
            }
            Some(RosterValue::Entry | RosterValue::Shard) => {}
        }
        return Ok(());
    }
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
            Some(RosterValue::Entry | RosterValue::Removal) => {}
        }
        return Ok(());
    }
    match projected {
        Some(RosterValue::Entry) => {
            queries::put_roster_entry(db, source.to_owned(), tag.to_owned(), slot.to_owned())
                .await?;
        }
        None => {
            queries::delete_roster_entry(db, source.to_owned(), tag.to_owned(), slot.to_owned())
                .await?;
        }
        Some(RosterValue::Shard | RosterValue::Removal) => {}
    }
    Ok(())
}

impl DatumSetStore {
    /// Verified entries by slot in a single source document, exactly as the source states them.
    /// Stated is not listed: a target some source carries a removal occurrence for is still here,
    /// and what the caller may do with a target is live authority, never this projection.
    pub async fn roster_entries(&self, source: &DocId) -> Res<BTreeSet<DatumKey>> {
        queries::roster_entries(&self.sql, source.to_string())
            .await?
            .into_iter()
            .map(|row| Ok(DatumKey::from_text(row.datum_tag, row.target)?))
            .collect()
    }

    /// The targets this source carries an editorial removal occurrence for, one row per occurrence
    /// taken to its target. A target stated by this or any other source is removed while one of
    /// these stands unreversed, so a caller takes the difference across a drawer's sources.
    pub async fn roster_removals(&self, source: &DocId) -> Res<BTreeSet<DocId>> {
        queries::roster_removals(&self.sql, source.to_string())
            .await?
            .into_iter()
            .map(|target| Ok(target.parse()?))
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
