// The `Send` auto-trait proof for the drawer `AddChild` handler's future
// (drawer/add_child.rs) unfolds subduction_keyhive's deeply generic async
// chain reached via BigRepo::remove_member_from_group, where every opaque
// `impl Future` adds several trait-selection frames. That overflows rustc's
// default 128-step recursion budget, which nightly reports as the crate-wide
// `recursion_depth_exceeding_limit` lint (rust-lang/rust#159228); raising the
// limit lets the proof complete.
#![recursion_limit = "256"]

use sqlite_rs as sqlite_rs_alias;

pub use big_cabinet_core::doc::DatumPatch;
pub use big_cabinet_core::doc::DatumStore;
pub use big_cabinet_core::doc::StoreError;
pub use big_cabinet_core::doc::StoreSnapshot;

pub mod authority;
pub use authority::Authority;
pub use authority::AuthorityError;
pub use authority::AuthorityHandler;
pub use authority::AuthorityService;
pub use authority::boot;

pub mod capability;

pub mod datum_store;
pub use datum_store::DatumStoreHandle;

pub mod doc;
pub use doc::DocAccess;
pub use doc::DocsConfig;
pub use doc::DocsHandler;
pub use doc::DocsRepo;
pub use doc::DocsService;
pub use doc::LedgerAccess;
pub use doc::boot as boot_docs;

mod drawer;
pub mod grants;
pub mod hive;

pub mod index;
pub use index::datum_ref::DatumRefStore;
pub use index::datum_set::DatumSetStore;

pub mod keyline_drawers;

pub mod schema;
pub use schema::SchemaHandle;
pub use schema::SchemaRegistration;
pub use schema::SchemaRegistrationGroup;
pub use schema::SchemaRepo;
pub use schema::SchemaRepoError;

#[cfg(test)]
mod test_poll;
