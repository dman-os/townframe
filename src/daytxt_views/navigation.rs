//! A profile owns its arrangement, not the locations it names (ADR 092).

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumPin;
use big_cabinet_core::DatumReference;
use big_cabinet_core::Location as CabinetLocation;
use big_cabinet_core::ReferenceDocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::datum::Extra;
use big_cabinet_core::dmeta::Uuid7;
use schemars::JsonSchema;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::location::Location;
use crate::location::LocationError;
use crate::query::FixedDrawer;
use crate::typed;

const VERSION: u64 = 1;

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Profile {
    pub version: u64,
    pub default_table: DatumPin,
    pub tables: Vec<DatumPin>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Table {
    pub version: u64,
    pub title: String,
    pub navigation: DatumPin,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub home: Option<Location>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Navigation {
    pub version: u64,
    pub entries: Vec<DatumPin>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Entry {
    pub version: u64,
    pub label: String,
    pub location: Location,
    #[serde(flatten)]
    pub extra: Extra,
}

/// A saved definition. Its presentation can use a guest's vocabulary, and its requested
/// source is independent of the drawer through which the definition was read.
#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct View {
    pub version: u64,
    pub title: String,
    pub presentation: DatumPin,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alternatives: Option<Vec<DatumPin>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<FixedDrawer>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ArrangementError {
    #[error("expected a current whole self reference to {0}")]
    Link(&'static str),
    #[error("missing arrangement record {0}")]
    Missing(DatumKey),
    #[error("malformed or unsupported arrangement record {0}")]
    Unsupported(DatumKey),
    #[error("duplicate arrangement identity {0}")]
    Duplicate(DatumKey),
    #[error("the default table is not listed")]
    DefaultTable,
    #[error("no entry at position {0}")]
    Position(usize),
    #[error(transparent)]
    Location(#[from] LocationError),
}

fn main<T: DatumMember>() -> DatumKey {
    DatumKey::from_text(T::ID, "main").unwrap()
}

fn link(key: DatumKey) -> DatumPin {
    let reference = DatumReference::new(ReferenceDocId::SelfDoc, key);
    DatumPin::new(CabinetLocation::new(reference, None).unwrap())
}

fn local<T: DatumMember>(pin: &DatumPin) -> Result<&DatumKey, ArrangementError> {
    let reference = pin.location().reference();
    if reference.document() != &ReferenceDocId::SelfDoc
        || !reference.heads().is_empty()
        || pin.location().fragment().is_some()
        || reference.key().tag().as_str() != T::ID
    {
        return Err(ArrangementError::Link(T::ID));
    }
    Ok(reference.key())
}

type Records = BTreeMap<DatumKey, Value>;

struct Reader<'a> {
    records: &'a Records,
    seen: BTreeSet<&'a DatumKey>,
}

impl Reader<'_> {
    fn get<T: DatumMember + DeserializeOwned>(
        &mut self,
        key: &DatumKey,
    ) -> Result<T, ArrangementError> {
        let (key, value) = self
            .records
            .get_key_value(key)
            .ok_or_else(|| ArrangementError::Missing(key.clone()))?;
        // An entry belongs to one sequence. Otherwise removing it from one table could
        // leave another table pointing at a deleted slot.
        if !self.seen.insert(key) {
            return Err(ArrangementError::Duplicate(key.clone()));
        }
        if value["$type"] != T::ID || value["version"] != VERSION {
            return Err(ArrangementError::Unsupported(key.clone()));
        }
        T::deserialize(value).map_err(|_| ArrangementError::Unsupported(key.clone()))
    }
}

/// Only the default navigation and its entries are editable. Retain the other records
/// verbatim, including other tables. Never look up an entry's destination to list it.
#[derive(Debug, Clone)]
pub struct Arrangement {
    fixed: Records,
    navigation_key: DatumKey,
    navigation: Navigation,
    entries: BTreeMap<DatumKey, Entry>,
}

impl Arrangement {
    pub fn new(title: String) -> Self {
        let table = Table {
            version: VERSION,
            title,
            navigation: link(main::<Navigation>()),
            home: None,
            extra: typed::<Table>(),
        };
        let profile = Profile {
            version: VERSION,
            default_table: link(main::<Table>()),
            tables: vec![link(main::<Table>())],
            extra: typed::<Profile>(),
        };
        Self {
            fixed: [
                (main::<Profile>(), serde_json::to_value(profile).unwrap()),
                (main::<Table>(), serde_json::to_value(table).unwrap()),
            ]
            .into(),
            navigation_key: main::<Navigation>(),
            navigation: Navigation {
                version: VERSION,
                entries: Vec::new(),
                extra: typed::<Navigation>(),
            },
            entries: BTreeMap::new(),
        }
    }

    /// Validate the entire listed graph at one frontier before allowing any edits.
    pub fn read(records: &Records) -> Result<Self, ArrangementError> {
        let mut reader = Reader {
            records,
            seen: BTreeSet::new(),
        };
        let profile: Profile = reader.get(&main::<Profile>())?;
        let default = local::<Table>(&profile.default_table)?;
        let mut selected = None;
        let mut entries = BTreeMap::new();
        for pin in &profile.tables {
            let key = local::<Table>(pin)?;
            let table: Table = reader.get(key)?;
            let nav = local::<Navigation>(&table.navigation)?;
            let navigation: Navigation = reader.get(nav)?;
            for pin in &navigation.entries {
                let id = local::<Entry>(pin)?;
                let entry: Entry = reader.get(id)?;
                if key == default {
                    entries.insert(id.clone(), entry);
                }
            }
            if key == default {
                selected = Some((nav.clone(), navigation));
            }
        }
        let (navigation_key, navigation) = selected.ok_or(ArrangementError::DefaultTable)?;
        let fixed = records
            .iter()
            .filter(|(key, _)| **key != navigation_key && !entries.contains_key(*key))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        Ok(Self {
            fixed,
            navigation_key,
            navigation,
            entries,
        })
    }

    pub fn datums(&self) -> Records {
        let mut records = self.fixed.clone();
        records.insert(
            self.navigation_key.clone(),
            serde_json::to_value(&self.navigation).unwrap(),
        );
        records.extend(
            self.entries
                .iter()
                .map(|(key, entry)| (key.clone(), serde_json::to_value(entry).unwrap())),
        );
        records
    }

    pub fn entries(&self) -> impl ExactSizeIterator<Item = (&DatumKey, &Entry)> {
        self.navigation.entries.iter().map(|pin| {
            let key = pin.location().reference().key();
            (key, &self.entries[key])
        })
    }

    /// Mint an occurrence once, not on each attempt to save it.
    pub fn pin(&mut self, label: String, location: Location) -> Result<DatumKey, ArrangementError> {
        location.fragment()?;
        let key = DatumKey::from_text(Entry::ID, Uuid7::new().to_string()).unwrap();
        let entry = Entry {
            version: VERSION,
            label,
            location,
            extra: typed::<Entry>(),
        };
        assert!(self.entries.insert(key.clone(), entry).is_none());
        self.navigation.entries.push(link(key.clone()));
        Ok(key)
    }

    pub fn rename(&mut self, key: &DatumKey, label: String) -> Result<(), ArrangementError> {
        self.entries
            .get_mut(key)
            .ok_or_else(|| ArrangementError::Missing(key.clone()))?
            .label = label;
        Ok(())
    }

    fn position(&self, key: &DatumKey) -> Result<usize, ArrangementError> {
        self.entries()
            .position(|(id, _)| id == key)
            .ok_or_else(|| ArrangementError::Missing(key.clone()))
    }

    pub fn move_to(&mut self, key: &DatumKey, index: usize) -> Result<(), ArrangementError> {
        if index >= self.entries.len() {
            return Err(ArrangementError::Position(index));
        }
        let from = self.position(key)?;
        let pin = self.navigation.entries.remove(from);
        self.navigation.entries.insert(index, pin);
        Ok(())
    }

    pub fn unpin(&mut self, key: &DatumKey) -> Result<(), ArrangementError> {
        let index = self.position(key)?;
        self.navigation.entries.remove(index);
        self.entries.remove(key);
        Ok(())
    }
}
