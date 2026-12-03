//! The database this crate runs on, per target: the native one, or `WebDb` in the browser.
//!
//! This is a crate-local stand-in for the per-target `Database` alias `sqlite_rs` is to export
//! (plan stage 2a-1). Every other use goes through the `SqliteDb` surface only, so when the alias
//! lands this module is deleted and the imports point at `sqlite_rs`.

#[cfg(not(target_arch = "wasm32"))]
pub(crate) use sqlite_rs::Database;
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub(crate) use sqlite_rs::WebDb as Database;

/// The write transaction of [`Database`].
pub(crate) type Tx = <Database as sqlite_rs::SqliteDb>::Write;
