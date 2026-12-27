//! The wire contracts a crate checks in, and how they may change.
//!
//! A method or a datum is declared in Rust, so nothing in a pull request shows its wire shape. The
//! crate that declares it checks in the [`Contract`] too, and keeps it current with a unit test
//! that calls [`assert_current`]. [`evolution`] says which changes a contract may make under one
//! NSID, and [`stability`] reads what each item declares about itself.
//!
//! It depends on `serde_json` alone: `xtask` links it, and must stay quick to build.

pub mod evolution;

mod files;
pub use files::Contract;
pub use files::assert_current;
pub use files::nsid_of;

pub mod items;
mod sidecar;
pub mod stability;
