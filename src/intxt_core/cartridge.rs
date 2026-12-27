//! Publishing intxt's records as a record-only cartridge: the Lexicons and storage sidecars a
//! node must admit before it can decode or write intxt records. Native record installation and the
//! browser shell both use this so they publish the same build.
use std::collections::BTreeMap;

use big_cabinet_core::datum::Bundle;
use big_cabinet_core::datum::Nsid;
use big_cabinet_core::datum::Universe;
use serde_json::Value;

use crate::UNIVERSE;

/// The schema a record-only intxt cartridge stages: every record's Lexicon, a sidecar for each
/// record that declares how the node stores it, and the build label derived from those schemas.
#[derive(Debug, Clone, PartialEq)]
pub struct RecordSchemas {
    pub lexicons: BTreeMap<Nsid, Value>,
    pub sidecars: BTreeMap<Nsid, Value>,
    /// The first 16 hex of the BLAKE3 over the Lexicons and sidecars.
    pub build: String,
}

impl RecordSchemas {
    pub fn new(records: &Universe) -> Self {
        fn declares_storage(value: &Value) -> bool {
            match value {
                Value::Object(map) => {
                    map.contains_key("x-automerge") || map.values().any(declares_storage)
                }
                Value::Array(items) => items.iter().any(declares_storage),
                _ => false,
            }
        }
        let bundle = Bundle::new(records, Vec::new());
        let nsid = |id: &str| id.parse::<Nsid>().expect("a record id is an NSID");
        let lexicons: BTreeMap<_, _> = bundle
            .lexicons()
            .expect("intxt's records are lexicon-aligned")
            .into_iter()
            .map(|lexicon| (nsid(&lexicon.id), lexicon.file))
            .collect();
        let sidecars: BTreeMap<_, _> = records
            .datums
            .iter()
            .filter_map(|datum| {
                let document = Value::from(
                    bundle
                        .document(&datum.name)
                        .expect("every declared record renders its document"),
                );
                declares_storage(&document).then(|| (nsid(&datum.id), document))
            })
            .collect();
        let published = serde_json::to_vec(&(&lexicons, &sidecars)).expect("schemas serialize");
        let build = blake3::hash(&published).to_hex()[..16].to_owned();
        Self {
            lexicons,
            sidecars,
            build,
        }
    }

    /// The version this build is published under. A published version never changes content, so
    /// the build suffix names exactly which schemas a node holds.
    pub fn version(&self) -> String {
        format!("0.1.0+{}", self.build)
    }
}

/// [`RecordSchemas::new`] for intxt's own records.
pub fn record_schemas() -> RecordSchemas {
    RecordSchemas::new(&UNIVERSE)
}
