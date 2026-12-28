// The declaration macro names this crate by path so that it resolves from any user of it; this
// alias is what makes the same expansion resolve inside the crate's own tests.
extern crate self as big_cabinet_core;

pub mod anchoring;
pub mod authority;
pub mod datum;
pub mod dmeta;
pub mod dnode;
pub mod doc;
pub mod doc_ticket;
pub mod dpath;
pub mod drawer;
pub mod invite;
pub mod profile;
pub mod query;
pub mod text;

pub mod reference;
pub use reference::ActorUrl;
pub use reference::DatumKey;
pub use reference::DatumPin;
pub use reference::DatumReference;
pub use reference::DatumTag;
pub use reference::DocId;
pub use reference::Location;
pub use reference::REFERENCE_SCHEME;
pub use reference::ReferenceDocId;
pub use reference::ReferenceError;
pub use reference::SELF_DOC;

pub mod schema_compat;

#[cfg(feature = "schemars")]
mod universe;
#[cfg(feature = "schemars")]
pub use universe::UNIVERSE;

#[cfg(test)]
mod contract;
#[cfg(test)]
mod protocol_wire;
