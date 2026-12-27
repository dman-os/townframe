//! The wire contracts a crate checks in, and how they may change.
//!
//! [`evolution`] says which changes a Lexicon and its sidecar may make under one NSID, and
//! [`stability`] reads what each item declares about itself.
//!
//! It depends on `serde_json` alone: `xtask` links it, and must stay quick to build.

pub mod evolution;
pub mod items;
mod sidecar;
pub mod stability;
