# Public API of `wash_plugin_sqlite`

Written by `cargo x guardrails api --package wash_plugin_sqlite --bless`.

External crates in signatures: `wash_runtime`, `wasmtime`.

## wash_plugin_sqlite

```rust
pub use binds_host::townframe::sqlite::sqlite_connection;

#[derive(Default)]
pub struct SqlPlugin;
impl SqlPlugin {
    pub const ID: &str = "townframe:sqlite";
    pub fn new() -> Self;
    pub fn create_connection(
        ctx: &mut SharedWashCtx,
        token: SqliteConnectionToken,
    ) -> wasmtime::Result<Resource<sqlite_connection::Connection>>;
}
impl HostPlugin for SqlPlugin;

pub struct SqliteConnectionToken {
    pub sqlite_file_path: String,
    pub db: Database,
}
impl SqliteConnectionToken {
    pub async fn begin_transaction(
        &self,
    ) -> Result<SqliteTransactionToken, sql_types::QueryError>;
    pub async fn begin_read_transaction(
        &self,
    ) -> Result<SqliteReadTransactionToken, sql_types::QueryError>;
}

pub struct SqliteReadTransactionToken(_);

pub struct SqliteTransactionToken(_);

impl sqlite_connection::Host for SharedWashCtx;
impl sqlite_connection::HostConnection for SharedWashCtx;
impl sqlite_connection::HostReadTransaction for SharedWashCtx;
impl sqlite_connection::HostTransaction for SharedWashCtx;
impl<T: 'static + Send> sqlite_connection::HostConnectionWithStore<T>
for HasSelf<SharedWashCtx>;
impl<T: 'static + Send> sqlite_connection::HostReadTransactionWithStore<T>
for HasSelf<SharedWashCtx>;
impl<T: 'static + Send> sqlite_connection::HostTransactionWithStore<T>
for HasSelf<SharedWashCtx>;
```
