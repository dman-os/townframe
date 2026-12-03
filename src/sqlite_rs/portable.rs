use std::sync::Arc;

/// One embedded migration. Portable: generated query modules name it on every target. The native
/// runtime and the browser's `WebDb` both apply it and judge their history table by the same
/// rules ([`validate_migrations`], [`judge_history`]), so the two cannot drift.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Migration<'sql> {
    pub version: i64,
    pub name: &'sql str,
    pub sql: &'sql str,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MigrationState {
    Applied,
    Pending,
}

/// Migration versions are the contiguous run 1, 2, 3, ...: a gap or a repeat is an authoring bug.
#[cfg_attr(
    all(target_arch = "wasm32", target_os = "wasi"),
    expect(
        dead_code,
        reason = "the wasip3 host applies migrations, not the guest"
    )
)]
pub(crate) fn validate_migrations(migrations: &[Migration<'_>]) -> SqlResult<()> {
    for (index, migration) in migrations.iter().enumerate() {
        let expected = i64::try_from(index).expect("migration count fits i64") + 1;
        if migration.version != expected {
            return Err(SqlError::InvalidQuery(format!(
                "migration versions must be contiguous starting at 1; expected {expected}, found {}",
                migration.version
            )));
        }
    }
    Ok(())
}

/// Judge a database's recorded `(version, checksum)` history, ordered by version, against the
/// migrations this build carries: it must be a prefix of them with unchanged checksums. What is
/// left of the list is pending.
#[cfg_attr(
    all(target_arch = "wasm32", target_os = "wasi"),
    expect(
        dead_code,
        reason = "the wasip3 host applies migrations, not the guest"
    )
)]
pub(crate) fn judge_history<'sql>(
    applied: &[(i64, String)],
    migrations: &[Migration<'sql>],
) -> SqlResult<Vec<(Migration<'sql>, MigrationState)>> {
    for (index, (version, stored)) in applied.iter().enumerate() {
        let Some(migration) = migrations.get(index) else {
            return Err(SqlError::Unexpected(format!(
                "database has unknown migration version {version}"
            )));
        };
        if *version != migration.version {
            return Err(SqlError::Unexpected(format!(
                "migration history is not a contiguous prefix at version {version}"
            )));
        }
        if *stored != checksum(migration.sql) {
            return Err(SqlError::Unexpected(format!(
                "migration {} ({}) checksum changed after being applied",
                migration.version, migration.name
            )));
        }
    }
    Ok(migrations
        .iter()
        .enumerate()
        .map(|(index, migration)| {
            (
                *migration,
                if index < applied.len() {
                    MigrationState::Applied
                } else {
                    MigrationState::Pending
                },
            )
        })
        .collect())
}

#[cfg_attr(
    all(target_arch = "wasm32", target_os = "wasi"),
    expect(
        dead_code,
        reason = "the wasip3 host applies migrations, not the guest"
    )
)]
pub(crate) fn checksum(sql: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in sql.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

#[derive(Clone, Debug, PartialEq)]
pub enum SqlValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

pub trait IntoValue {
    fn into_value(self) -> SqlValue;
}
impl IntoValue for SqlValue {
    fn into_value(self) -> SqlValue {
        self
    }
}
impl IntoValue for bool {
    fn into_value(self) -> SqlValue {
        SqlValue::Integer(i64::from(self))
    }
}
impl IntoValue for &String {
    fn into_value(self) -> SqlValue {
        SqlValue::Text(self.clone())
    }
}
impl IntoValue for i64 {
    fn into_value(self) -> SqlValue {
        SqlValue::Integer(self)
    }
}
impl IntoValue for i32 {
    fn into_value(self) -> SqlValue {
        SqlValue::Integer(i64::from(self))
    }
}
impl IntoValue for f64 {
    fn into_value(self) -> SqlValue {
        SqlValue::Real(self)
    }
}
impl IntoValue for String {
    fn into_value(self) -> SqlValue {
        SqlValue::Text(self)
    }
}
impl IntoValue for &str {
    fn into_value(self) -> SqlValue {
        SqlValue::Text(self.to_string())
    }
}
impl IntoValue for Vec<u8> {
    fn into_value(self) -> SqlValue {
        SqlValue::Blob(self)
    }
}
impl IntoValue for &[u8] {
    fn into_value(self) -> SqlValue {
        SqlValue::Blob(self.to_vec())
    }
}
impl<T: IntoValue> IntoValue for Option<T> {
    fn into_value(self) -> SqlValue {
        match self {
            Some(value) => value.into_value(),
            None => SqlValue::Null,
        }
    }
}

/// Decode a value out of a row. This is the whole row-mapping surface:
/// codegen emits calls to `row.get::<T>("column")`.
pub trait FromValue: Sized {
    fn from_value(value: &SqlValue, column: &str) -> SqlResult<Self>;
}

impl FromValue for SqlValue {
    fn from_value(value: &SqlValue, _: &str) -> SqlResult<Self> {
        Ok(value.clone())
    }
}

macro_rules! from_value {
    ($t:ty, $pat:pat => $out:expr) => {
        impl FromValue for $t {
            fn from_value(value: &SqlValue, column: &str) -> SqlResult<Self> {
                match value {
                    $pat => Ok($out),
                    other => Err(SqlError::Decode {
                        column: column.to_string(),
                        message: format!("expected {}, got {other:?}", stringify!($t)),
                    }),
                }
            }
        }
    };
}
from_value!(i64, SqlValue::Integer(value) => *value);
from_value!(String, SqlValue::Text(value) => value.clone());
from_value!(Vec<u8>, SqlValue::Blob(value) => value.clone());
from_value!(bool, SqlValue::Integer(value) => *value != 0);
impl FromValue for f64 {
    fn from_value(value: &SqlValue, column: &str) -> SqlResult<Self> {
        match value {
            SqlValue::Real(value) => Ok(*value),
            // SQLite is dynamically typed: an integral REAL may come back
            // as INTEGER storage.
            SqlValue::Integer(value) => Ok(*value as f64),
            other => Err(SqlError::Decode {
                column: column.to_string(),
                message: format!("expected f64, got {other:?}"),
            }),
        }
    }
}
impl<T: FromValue> FromValue for Option<T> {
    fn from_value(value: &SqlValue, column: &str) -> SqlResult<Self> {
        match value {
            SqlValue::Null => Ok(None),
            value => T::from_value(value, column).map(Some),
        }
    }
}
impl FromValue for u64 {
    fn from_value(value: &SqlValue, column: &str) -> SqlResult<Self> {
        let integer = i64::from_value(value, column)?;
        u64::try_from(integer).map_err(|_| SqlError::Decode {
            column: column.to_string(),
            message: format!("negative integer {integer} does not fit u64"),
        })
    }
}

/// Column names once, positional values per row. (Carrying the column
/// name on every row entry is the WIT v1 mistake not repeated here.)
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ResultSet {
    pub columns: Arc<[String]>,
    pub rows: Vec<Row>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    pub(crate) columns: Arc<[String]>,
    pub(crate) values: Vec<SqlValue>,
}

impl Row {
    pub fn from_values(columns: Arc<[String]>, values: Vec<SqlValue>) -> Self {
        Self { columns, values }
    }
    pub fn into_values(self) -> Vec<SqlValue> {
        self.values
    }
    pub fn get<T: FromValue>(&self, column: &str) -> SqlResult<T> {
        let idx = self
            .columns
            .iter()
            .position(|name| name == column)
            .ok_or_else(|| SqlError::Decode {
                column: column.to_string(),
                message: "column not present in result".into(),
            })?;
        T::from_value(&self.values[idx], column)
    }

    pub fn value_at(&self, index: usize) -> Option<&SqlValue> {
        self.values.get(index)
    }
    pub fn get_at<T: FromValue>(&self, index: usize) -> SqlResult<T> {
        let value = self.values.get(index).ok_or_else(|| SqlError::Decode {
            column: format!("#{index}"),
            message: "column index out of range".into(),
        })?;
        T::from_value(value, self.columns.get(index).map_or("#?", String::as_str))
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ExecuteResult {
    pub rows_affected: u64,
    pub last_insert_rowid: i64,
    pub result_set: ResultSet,
}

/// Mirrors `townframe:sqlite`'s `query-error` so the host maps ~1:1.
#[derive(Debug, thiserror::Error)]
pub enum SqlError {
    #[error("invalid params: {0}")]
    InvalidParams(String),
    #[error("invalid query: {0}")]
    InvalidQuery(String),
    #[error("decode error at column '{column}': {message}")]
    Decode { column: String, message: String },
    #[error("query returned no rows")]
    NoRows,
    #[error("query returned more than one row")]
    TooManyRows,
    /// Another connection holds the lock this statement needs: `SQLITE_BUSY` or `SQLITE_LOCKED`,
    /// taken from the result code, never the message. Retrying the transaction may succeed.
    #[error("database busy: {0}")]
    Busy(String),
    #[error("sqlite runtime closed")]
    Closed,
    #[error("{0}")]
    Unexpected(String),
}

pub type SqlResult<T> = Result<T, SqlError>;

/// The statements over a history table, by the builder because the table is named at runtime
/// (every unit has its own). Native and the browser's `WebDb` run the same text, so the history
/// they leave is the same.
#[cfg_attr(
    all(target_arch = "wasm32", target_os = "wasi"),
    expect(
        dead_code,
        reason = "the wasip3 host applies migrations, not the guest"
    )
)]
pub(crate) mod history_table {
    use crate::Sql;

    pub(crate) fn create(table: &str) -> Sql {
        let mut sql = Sql::new("CREATE TABLE IF NOT EXISTS ");
        sql.ident(table)
            .push(" (version INTEGER PRIMARY KEY, name TEXT NOT NULL, checksum TEXT NOT NULL)");
        sql
    }

    pub(crate) fn select(table: &str) -> Sql {
        let mut sql = Sql::new("SELECT version, checksum FROM ");
        sql.ident(table).push(" ORDER BY version");
        sql
    }

    /// Binds `(version, name, checksum)` as the positional parameters `?1`, `?2` and `?3`.
    pub(crate) fn insert(table: &str) -> Sql {
        let mut sql = Sql::new("INSERT INTO ");
        sql.ident(table)
            .push(" (version, name, checksum) VALUES (?1, ?2, ?3)");
        sql
    }
}

/// Whether the history table named `:table_name` exists: one row, one boolean column. Its text is
/// the checked file of the crate's own query unit, since only the history table's name varies
/// and that is a bound value here.
#[cfg_attr(
    all(target_arch = "wasm32", target_os = "wasi"),
    expect(
        dead_code,
        reason = "the wasip3 host applies migrations, not the guest"
    )
)]
pub(crate) const MIGRATION_TABLE_EXISTS_SQL: &str =
    include_str!("sqlite/queries/migration_table_exists.sql");
