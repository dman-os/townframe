//! The driver over real SQLite: a hive that holds our identity, and a peer keyhive in memory that
//! founds a document, makes us an admin of it and sends us the events. Each module below is one
//! of the driver's promises, checked through the [`Handle`](super::Handle) a hub would use.

mod access;
mod access_feed;
mod cards;
mod closure;
mod conformance;
mod costs;
pub(crate) mod documents;
mod ephemeral_keys;
mod founding;
mod generative;
mod individuals;
pub(crate) mod keys;
mod laws;
mod locked;
mod policy;
mod relay;
mod remote_parents;
mod serve;
mod sibling_keys;
pub(crate) mod world;
