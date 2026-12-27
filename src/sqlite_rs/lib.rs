//! Portable SQLite query and result abstractions.
//!
//! The browser (`wasm32-unknown-unknown`) has `WebDb`, SQLite compiled from Rust over an in-memory or OPFS
//! VFS (`web.rs`). Native builds additionally expose `SqliteRuntime`, which runs SQLite either on a pool of
//! worker threads or inline on the calling task (`Execution`). WASM builds use the same
//! values, row decoding, cardinality checks, and executor traits over the `townframe:sqlite`
//! component interface, and `WitDb` is the `SqliteDb` a guest gets from its host connection.

#[cfg(test)]
pub use crate as sqlite_rs_alias;

mod portable;
pub use portable::ExecuteResult;
pub use portable::FromValue;
pub use portable::IntoValue;
pub use portable::Migration;
pub use portable::MigrationState;
pub use portable::ResultSet;
pub use portable::Row;
pub use portable::SqlError;
pub use portable::SqlResult;
pub use portable::SqlValue;

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
mod web;
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub use web::WebDb;
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub use web::WebRead;
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub use web::WebWrite;
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub use web::install_opfs_pool;

/// The database handle, under one name on every target: [`WebDb`] in the browser, and the
/// native `Database` elsewhere. A caller names `sqlite_rs::Database` and needs no `cfg`.
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub type Database = WebDb;
/// The write transaction under one name on every target: [`WebWrite`] in the browser.
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub type Tx = WebWrite;
/// The read snapshot under one name on every target: [`WebRead`] in the browser.
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub type ReadTx = WebRead;

#[cfg(not(target_arch = "wasm32"))]
mod native;
#[cfg(not(target_arch = "wasm32"))]
pub use native::Database;
#[cfg(not(target_arch = "wasm32"))]
pub use native::Execution;
#[cfg(not(target_arch = "wasm32"))]
pub use native::INSTR_SQL; // INSTR
#[cfg(not(target_arch = "wasm32"))]
pub use native::INSTR_SQL_CALLERS; // INSTR
#[cfg(not(target_arch = "wasm32"))]
pub use native::INSTR_WRITE_HOLD; // INSTR
#[cfg(not(target_arch = "wasm32"))]
pub use native::ReadTx;
#[cfg(not(target_arch = "wasm32"))]
pub use native::RuntimeConfig;
#[cfg(not(target_arch = "wasm32"))]
pub use native::Savepoint;
#[cfg(not(target_arch = "wasm32"))]
pub use native::SqliteRuntime;
#[cfg(not(target_arch = "wasm32"))]
pub use native::Tx;
#[cfg(not(target_arch = "wasm32"))]
pub use native::init_sqlite_vec;
#[cfg(not(target_arch = "wasm32"))]
pub use native::migration_status;
#[cfg(not(target_arch = "wasm32"))]
pub use native::run_migrations;

#[cfg(not(target_arch = "wasm32"))]
pub use native::test_support;

#[cfg(test)]
pub mod gen_tests;

mod faulty;
pub use faulty::Arm;
pub use faulty::Fault;
pub use faulty::FaultyDb;
pub use faulty::FaultyRead;
pub use faulty::FaultyWrite;
pub use faulty::Statement;

mod handle;
pub use handle::ScopedFuture;
pub use handle::SqliteDb;

mod shared;
pub use shared::Reader;
pub use shared::SharedTx;

mod wit;
pub use wit::WitConnection;
pub use wit::WitDb;
pub use wit::WitRead;
pub use wit::WitWrite;

mod query;
pub use query::BackendRef;
pub use query::BindTuple;
pub use query::Executor;
pub use query::FromRow;
pub use query::IntoParams;
pub use query::Json;
pub use query::QueryExecutor;
pub use query::Sql;
pub use query::SqliteBackend;
pub use query::SqliteReadBackend;
