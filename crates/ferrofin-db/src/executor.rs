//! A provider-neutral connection, transaction and row.
//!
//! This is Ferrofin's analogue of Jellyfin's `JellyfinDbContext`: application
//! code names these types, never `SqliteConnection` or `PgConnection`. The
//! backend-specific work stays here, in `ferrofin-db`.

use sqlx::pool::PoolConnection;
use sqlx::{
    Arguments as _, AssertSqlSafe, Column as _, PgConnection, Postgres, Row as _, Sqlite,
    SqliteConnection, TypeInfo as _, ValueRef as _,
};

use crate::backend::DbDialect;
use crate::database::Database;
use crate::dialect::Sql;
use crate::transfer::{TransferError, Value};

/// Why an execution failed.
#[derive(Debug, thiserror::Error)]
pub enum ExecError {
    /// A database error.
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
    /// A value could not be mapped.
    #[error(transparent)]
    Transfer(#[from] TransferError),
    /// A NULL was bound without the PostgreSQL type it must take.
    #[error("a NULL bind needs its PostgreSQL type; use Sql::bind_typed")]
    UntypedNull,
    /// PostgreSQL returned a column type this row model does not map yet.
    #[error("PostgreSQL column type `{0}` is not mapped yet")]
    UnsupportedType(String),
    /// A query's result did not carry a column it needs.
    #[error("the result is missing column `{0}`")]
    MissingColumn(String),
}

impl From<ExecError> for crate::DbError {
    fn from(error: ExecError) -> Self {
        match error {
            ExecError::Sqlx(error) => Self::from(error),
            other => Self::from(sqlx::Error::Protocol(other.to_string())),
        }
    }
}

impl From<ExecError> for sqlx::Error {
    fn from(error: ExecError) -> Self {
        match error {
            ExecError::Sqlx(error) => error,
            other => Self::Protocol(other.to_string()),
        }
    }
}

/// One row from either backend, columns in projection order.
///
/// Duplicate output column names are preserved positionally (a join or
/// `SELECT *, <computed>` can project the same name twice): [`DbRow::at`]
/// reads the i-th column, while a by-name read returns the first column
/// of that name.
#[derive(Debug, Clone, PartialEq)]
pub struct DbRow {
    /// `(name, value)` pairs in projection order, duplicates included.
    columns: Vec<(String, Value)>,
}

impl DbRow {
    /// The value of the first column named `name`, in projection order:
    /// with duplicate names (see the struct docs) the earliest wins, so a
    /// `SELECT *` read by name sees the table's own column, not a later
    /// same-named computed one. `None` when no column has that name.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&Value> {
        self.columns
            .iter()
            .find(|(column, _)| column == name)
            .map(|(_, value)| value)
    }

    /// The text of column `name`, `None` when it is absent or not text.
    #[must_use]
    pub fn text(&self, name: &str) -> Option<&str> {
        match self.get(name) {
            Some(Value::Text(text)) => Some(text),
            _ => None,
        }
    }

    /// The integer of column `name`, `None` when it is absent or not an
    /// integer.
    #[must_use]
    pub fn integer(&self, name: &str) -> Option<i64> {
        match self.get(name) {
            Some(Value::Integer(integer)) => Some(*integer),
            _ => None,
        }
    }

    /// The column names, in order, duplicates included.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.columns.iter().map(|(name, _)| name.as_str())
    }

    /// The value of the column at `index`, in query order: for a tuple
    /// projection whose column names are not stable across backends, and
    /// the only sound read when a name appears twice.
    #[must_use]
    pub fn at(&self, index: usize) -> Option<&Value> {
        self.columns.get(index).map(|(_, value)| value)
    }
}

/// The PostgreSQL advisory-lock key every [`Database::begin_write`]
/// transaction takes first, standing in for SQLite's single writer under
/// `BEGIN IMMEDIATE` (`PG-08`).
///
/// One fixed constant for the whole database, not a hash of anything: the lock
/// is the writer itself, shared by every connection and every process that
/// opens the database. `0x4645_5252_4f46_494e` is ASCII "FERROFIN", so a
/// `pg_locks` dump is recognizable. It must never change: a rolling update
/// runs the old and the new binary against one database, and a different key
/// would let them write concurrently.
pub(crate) const WRITER_LOCK_KEY: i64 = 0x4645_5252_4f46_494e;

/// A pooled connection to either backend.
#[derive(Debug)]
pub enum DbConnection {
    /// SQLite.
    Sqlite(PoolConnection<Sqlite>),
    /// PostgreSQL.
    Postgres(PoolConnection<Postgres>),
}

/// A transaction on either backend.
#[derive(Debug)]
pub enum DbTransaction {
    /// SQLite.
    Sqlite(sqlx::Transaction<'static, Sqlite>),
    /// PostgreSQL.
    Postgres(sqlx::Transaction<'static, Postgres>),
}

impl Database {
    /// Takes a connection for reads.
    ///
    /// # Errors
    /// A pool error.
    ///
    /// # Panics
    /// Only if the backend reported PostgreSQL but held no PostgreSQL pool,
    /// which cannot happen.
    pub async fn acquire(&self) -> Result<DbConnection, ExecError> {
        match self.backend() {
            crate::backend::DatabaseBackend::Sqlite => {
                Ok(DbConnection::Sqlite(self.pool().acquire().await?))
            }
            crate::backend::DatabaseBackend::Postgres => Ok(DbConnection::Postgres(
                self.postgres_pool()
                    .expect("backend said postgres")
                    .acquire()
                    .await?,
            )),
        }
    }

    /// Takes a connection for writes.
    ///
    /// # Errors
    /// A pool error.
    ///
    /// # Panics
    /// Only if the backend reported PostgreSQL but held no PostgreSQL pool,
    /// which cannot happen.
    pub async fn acquire_writer(&self) -> Result<DbConnection, ExecError> {
        match self.backend() {
            crate::backend::DatabaseBackend::Sqlite => {
                Ok(DbConnection::Sqlite(self.writer().acquire().await?))
            }
            crate::backend::DatabaseBackend::Postgres => Ok(DbConnection::Postgres(
                self.postgres_pool()
                    .expect("backend said postgres")
                    .acquire()
                    .await?,
            )),
        }
    }

    /// Starts a write transaction.
    ///
    /// # Errors
    /// A pool error.
    ///
    /// # Panics
    /// Only if the backend reported PostgreSQL but held no PostgreSQL pool,
    /// which cannot happen.
    pub async fn begin(&self) -> Result<DbTransaction, ExecError> {
        match self.backend() {
            crate::backend::DatabaseBackend::Sqlite => {
                Ok(DbTransaction::Sqlite(self.writer().begin().await?))
            }
            crate::backend::DatabaseBackend::Postgres => Ok(DbTransaction::Postgres(
                self.postgres_pool()
                    .expect("backend said postgres")
                    .begin()
                    .await?,
            )),
        }
    }

    /// Starts a write transaction that takes the writer up front, for a
    /// read-then-write that must not race another writer.
    ///
    /// SQLite uses `BEGIN IMMEDIATE`, exactly as the request paths always
    /// have: it takes the database's write lock before the first read, so a
    /// transaction that reads and then writes cannot fail its first write on
    /// a snapshot another writer moved on (`SQLITE_BUSY_SNAPSHOT`).
    ///
    /// PostgreSQL has no `BEGIN IMMEDIATE`, so the same exclusivity is the
    /// transaction-scoped advisory lock [`WRITER_LOCK_KEY`] taken as the
    /// transaction's first statement (`PG-08`,
    /// `docs/investigations/postgres-ha-distributed.md`): every
    /// read-then-write transaction queues behind the one before it, on this
    /// connection or another process's, and the lock is released at commit or
    /// rollback (even when the process dies). Taking it before the first read
    /// is what matters: under the default `READ COMMITTED`, each statement
    /// reads the latest committed state, so once the lock is granted the
    /// reads that follow see every earlier writer's commit.
    ///
    /// # Errors
    /// A pool error, or an error taking the advisory lock.
    ///
    /// # Panics
    /// Only if the backend reported PostgreSQL but held no PostgreSQL pool,
    /// which cannot happen.
    pub async fn begin_write(&self) -> Result<DbTransaction, ExecError> {
        match self.backend() {
            crate::backend::DatabaseBackend::Sqlite => Ok(DbTransaction::Sqlite(
                self.writer().begin_with("BEGIN IMMEDIATE").await?,
            )),
            crate::backend::DatabaseBackend::Postgres => {
                let mut transaction = self
                    .postgres_pool()
                    .expect("backend said postgres")
                    .begin()
                    .await?;
                // `BEGIN IMMEDIATE`'s write lock, as PostgreSQL's
                // transaction-scoped advisory lock. It is the first statement,
                // before any read, and it is held until commit or rollback.
                sqlx::query("SELECT pg_advisory_xact_lock($1)")
                    .bind(WRITER_LOCK_KEY)
                    .execute(&mut *transaction)
                    .await?;
                Ok(DbTransaction::Postgres(transaction))
            }
        }
    }
}

impl DbConnection {
    /// The dialect of this connection.
    #[must_use]
    pub fn dialect(&self) -> DbDialect {
        match self {
            Self::Sqlite(_) => DbDialect::Sqlite,
            Self::Postgres(_) => DbDialect::Postgres,
        }
    }

    /// Runs `sql`, returning the rows affected.
    ///
    /// # Errors
    /// A database error, or a bind this backend cannot map.
    pub async fn execute(&mut self, sql: &Sql) -> Result<u64, ExecError> {
        match self {
            Self::Sqlite(conn) => sqlite_execute(conn, sql).await,
            Self::Postgres(conn) => postgres_execute(conn, sql).await,
        }
    }

    /// Runs `sql` and reads every row.
    ///
    /// # Errors
    /// A database error, or a value this row model cannot map.
    pub async fn fetch_all(&mut self, sql: &Sql) -> Result<Vec<DbRow>, ExecError> {
        match self {
            Self::Sqlite(conn) => sqlite_fetch_all(conn, sql).await,
            Self::Postgres(conn) => postgres_fetch_all(conn, sql).await,
        }
    }
}

impl DbTransaction {
    /// The dialect of this transaction.
    #[must_use]
    pub fn dialect(&self) -> DbDialect {
        match self {
            Self::Sqlite(_) => DbDialect::Sqlite,
            Self::Postgres(_) => DbDialect::Postgres,
        }
    }

    /// Runs `sql`, returning the rows affected.
    ///
    /// # Errors
    /// A database error, or a bind this backend cannot map.
    pub async fn execute(&mut self, sql: &Sql) -> Result<u64, ExecError> {
        match self {
            Self::Sqlite(tx) => sqlite_execute(tx, sql).await,
            Self::Postgres(tx) => postgres_execute(tx, sql).await,
        }
    }

    /// Runs `sql` and reads every row.
    ///
    /// # Errors
    /// A database error, or a value this row model cannot map.
    pub async fn fetch_all(&mut self, sql: &Sql) -> Result<Vec<DbRow>, ExecError> {
        match self {
            Self::Sqlite(tx) => sqlite_fetch_all(tx, sql).await,
            Self::Postgres(tx) => postgres_fetch_all(tx, sql).await,
        }
    }

    /// Commits.
    ///
    /// # Errors
    /// A database error.
    pub async fn commit(self) -> Result<(), ExecError> {
        match self {
            Self::Sqlite(tx) => tx.commit().await?,
            Self::Postgres(tx) => tx.commit().await?,
        }
        Ok(())
    }

    /// Rolls back.
    ///
    /// # Errors
    /// A database error.
    pub async fn rollback(self) -> Result<(), ExecError> {
        match self {
            Self::Sqlite(tx) => tx.rollback().await?,
            Self::Postgres(tx) => tx.rollback().await?,
        }
        Ok(())
    }
}

/// The arguments of `sql` for SQLite.
fn sqlite_arguments(sql: &Sql) -> Result<sqlx::sqlite::SqliteArguments, ExecError> {
    let mut arguments = sqlx::sqlite::SqliteArguments::default();
    for bind in sql.binds() {
        match &bind.value {
            Value::Null => arguments.add(None::<i64>),
            Value::Integer(integer) => arguments.add(*integer),
            Value::Real(real) => arguments.add(*real),
            Value::Text(text) => arguments.add(text.as_str()),
            Value::Blob(blob) => arguments.add(blob.as_slice()),
        }
        .map_err(sqlx::Error::Encode)?;
    }
    Ok(arguments)
}

/// Runs `sql` on a SQLite connection.
async fn sqlite_execute(conn: &mut SqliteConnection, sql: &Sql) -> Result<u64, ExecError> {
    let text = sql.render(DbDialect::Sqlite);
    let arguments = sqlite_arguments(sql)?;
    Ok(
        sqlx::query_with::<Sqlite, _>(AssertSqlSafe(text), arguments)
            .execute(&mut *conn)
            .await?
            .rows_affected(),
    )
}

/// Reads every row of `sql` from a SQLite connection.
async fn sqlite_fetch_all(conn: &mut SqliteConnection, sql: &Sql) -> Result<Vec<DbRow>, ExecError> {
    let text = sql.render(DbDialect::Sqlite);
    let arguments = sqlite_arguments(sql)?;
    let rows = sqlx::query_with::<Sqlite, _>(AssertSqlSafe(text), arguments)
        .fetch_all(&mut *conn)
        .await?;
    rows.iter()
        .map(|row| {
            let names: Vec<String> = row
                .columns()
                .iter()
                .map(|column| column.name().to_owned())
                .collect();
            let values = crate::transfer::sqlite_row_values(row, names.len())?;
            Ok(DbRow {
                columns: names.into_iter().zip(values).collect(),
            })
        })
        .collect()
}

/// Runs `sql` on a PostgreSQL connection.
async fn postgres_execute(conn: &mut PgConnection, sql: &Sql) -> Result<u64, ExecError> {
    let text = sql.render(DbDialect::Postgres);
    let arguments = postgres_arguments(sql)?;
    Ok(
        sqlx::query_with::<Postgres, _>(AssertSqlSafe(text), arguments)
            .execute(&mut *conn)
            .await?
            .rows_affected(),
    )
}

/// Reads every row of `sql` from a PostgreSQL connection.
async fn postgres_fetch_all(conn: &mut PgConnection, sql: &Sql) -> Result<Vec<DbRow>, ExecError> {
    let text = sql.render(DbDialect::Postgres);
    let arguments = postgres_arguments(sql)?;
    let rows = sqlx::query_with::<Postgres, _>(AssertSqlSafe(text), arguments)
        .fetch_all(&mut *conn)
        .await?;
    rows.iter().map(postgres_row).collect()
}

/// The typed arguments of `sql` for PostgreSQL.
fn postgres_arguments(sql: &Sql) -> Result<sqlx::postgres::PgArguments, ExecError> {
    let mut arguments = sqlx::postgres::PgArguments::default();
    for bind in sql.binds() {
        match (&bind.value, bind.pg_type) {
            (Value::Integer(integer), _) => arguments.add(*integer).map_err(sqlx::Error::Encode)?,
            (Value::Real(real), _) => arguments.add(*real).map_err(sqlx::Error::Encode)?,
            (Value::Text(text), _) => arguments.add(text.as_str()).map_err(sqlx::Error::Encode)?,
            (Value::Blob(blob), _) => arguments
                .add(blob.as_slice())
                .map_err(sqlx::Error::Encode)?,
            (Value::Null, Some("bigint")) => {
                arguments.add(None::<i64>).map_err(sqlx::Error::Encode)?;
            }
            (Value::Null, Some("text")) => {
                arguments.add(None::<String>).map_err(sqlx::Error::Encode)?;
            }
            (Value::Null, Some("bytea")) => arguments
                .add(None::<Vec<u8>>)
                .map_err(sqlx::Error::Encode)?,
            (Value::Null, Some("double precision")) => {
                arguments.add(None::<f64>).map_err(sqlx::Error::Encode)?;
            }
            (Value::Null, Some(other)) => {
                return Err(ExecError::UnsupportedType(other.to_owned()));
            }
            (Value::Null, None) => return Err(ExecError::UntypedNull),
        }
    }
    Ok(arguments)
}

/// Maps one PostgreSQL row.
fn postgres_row(row: &sqlx::postgres::PgRow) -> Result<DbRow, ExecError> {
    let mut columns = Vec::new();
    for (i, column) in row.columns().iter().enumerate() {
        let raw = row.try_get_raw(i)?;
        let value = if raw.is_null() {
            Value::Null
        } else {
            match raw.type_info().name() {
                "INT8" => Value::Integer(row.try_get::<i64, _>(i)?),
                "INT4" => Value::Integer(i64::from(row.try_get::<i32, _>(i)?)),
                "INT2" => Value::Integer(i64::from(row.try_get::<i16, _>(i)?)),
                "BOOL" => Value::Integer(i64::from(row.try_get::<bool, _>(i)?)),
                "TEXT" | "VARCHAR" | "NAME" => Value::Text(row.try_get::<String, _>(i)?),
                "BYTEA" => Value::Blob(row.try_get::<Vec<u8>, _>(i)?),
                "FLOAT8" => Value::Real(row.try_get::<f64, _>(i)?),
                other => return Err(ExecError::UnsupportedType(other.to_owned())),
            }
        };
        columns.push((column.name().to_owned(), value));
    }
    Ok(DbRow { columns })
}

/// Anything a ported function can run SQL on: a backend connection or
/// transaction, or the neutral [`DbConnection`]/[`DbTransaction`].
///
/// This lets a function be ported one at a time: its callers keep passing a
/// `Transaction<Sqlite>` (which implements this), while its new test can pass a
/// [`DbTransaction`] on PostgreSQL.
#[async_trait::async_trait]
pub trait DbExec: Send {
    /// The dialect of this executor.
    fn dialect(&self) -> DbDialect;
    /// Runs `sql`, returning the rows affected.
    async fn execute(&mut self, sql: &Sql) -> Result<u64, ExecError>;
    /// Runs `sql` and reads every row.
    async fn fetch_all(&mut self, sql: &Sql) -> Result<Vec<DbRow>, ExecError>;
}

#[async_trait::async_trait]
impl DbExec for DbConnection {
    fn dialect(&self) -> DbDialect {
        DbConnection::dialect(self)
    }
    async fn execute(&mut self, sql: &Sql) -> Result<u64, ExecError> {
        DbConnection::execute(self, sql).await
    }
    async fn fetch_all(&mut self, sql: &Sql) -> Result<Vec<DbRow>, ExecError> {
        DbConnection::fetch_all(self, sql).await
    }
}

#[async_trait::async_trait]
impl DbExec for DbTransaction {
    fn dialect(&self) -> DbDialect {
        DbTransaction::dialect(self)
    }
    async fn execute(&mut self, sql: &Sql) -> Result<u64, ExecError> {
        DbTransaction::execute(self, sql).await
    }
    async fn fetch_all(&mut self, sql: &Sql) -> Result<Vec<DbRow>, ExecError> {
        DbTransaction::fetch_all(self, sql).await
    }
}

#[async_trait::async_trait]
impl DbExec for SqliteConnection {
    fn dialect(&self) -> DbDialect {
        DbDialect::Sqlite
    }
    async fn execute(&mut self, sql: &Sql) -> Result<u64, ExecError> {
        sqlite_execute(self, sql).await
    }
    async fn fetch_all(&mut self, sql: &Sql) -> Result<Vec<DbRow>, ExecError> {
        sqlite_fetch_all(self, sql).await
    }
}

#[async_trait::async_trait]
impl DbExec for PgConnection {
    fn dialect(&self) -> DbDialect {
        DbDialect::Postgres
    }
    async fn execute(&mut self, sql: &Sql) -> Result<u64, ExecError> {
        postgres_execute(self, sql).await
    }
    async fn fetch_all(&mut self, sql: &Sql) -> Result<Vec<DbRow>, ExecError> {
        postgres_fetch_all(self, sql).await
    }
}

#[async_trait::async_trait]
impl DbExec for PoolConnection<Sqlite> {
    fn dialect(&self) -> DbDialect {
        DbDialect::Sqlite
    }
    async fn execute(&mut self, sql: &Sql) -> Result<u64, ExecError> {
        sqlite_execute(self, sql).await
    }
    async fn fetch_all(&mut self, sql: &Sql) -> Result<Vec<DbRow>, ExecError> {
        sqlite_fetch_all(self, sql).await
    }
}

#[async_trait::async_trait]
impl DbExec for PoolConnection<Postgres> {
    fn dialect(&self) -> DbDialect {
        DbDialect::Postgres
    }
    async fn execute(&mut self, sql: &Sql) -> Result<u64, ExecError> {
        postgres_execute(self, sql).await
    }
    async fn fetch_all(&mut self, sql: &Sql) -> Result<Vec<DbRow>, ExecError> {
        postgres_fetch_all(self, sql).await
    }
}

#[async_trait::async_trait]
impl DbExec for sqlx::Transaction<'_, Sqlite> {
    fn dialect(&self) -> DbDialect {
        DbDialect::Sqlite
    }
    async fn execute(&mut self, sql: &Sql) -> Result<u64, ExecError> {
        sqlite_execute(self, sql).await
    }
    async fn fetch_all(&mut self, sql: &Sql) -> Result<Vec<DbRow>, ExecError> {
        sqlite_fetch_all(self, sql).await
    }
}

#[async_trait::async_trait]
impl DbExec for sqlx::Transaction<'_, Postgres> {
    fn dialect(&self) -> DbDialect {
        DbDialect::Postgres
    }
    async fn execute(&mut self, sql: &Sql) -> Result<u64, ExecError> {
        postgres_execute(self, sql).await
    }
    async fn fetch_all(&mut self, sql: &Sql) -> Result<Vec<DbRow>, ExecError> {
        postgres_fetch_all(self, sql).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::Connection as _;

    /// Creates, fills and reads one table on whichever backend `db` is.
    async fn exercise(db: &Database) {
        let data_type = if db.is_sqlite() { "BLOB" } else { "BYTEA" };
        let mut conn = db.acquire().await.expect("acquire");
        conn.execute(&Sql::new(format!(
            r#"CREATE TABLE "Exec" ("Id" BIGINT PRIMARY KEY, "Name" TEXT, "Data" {data_type})"#
        )))
        .await
        .expect("create");
        conn.execute(&Sql::new(r#"DELETE FROM "Exec""#))
            .await
            .expect("clear");
        let mut insert = Sql::new(r#"INSERT INTO "Exec" ("Id", "Name", "Data") VALUES (?, ?, ?)"#);
        insert
            .bind(Value::Integer(7))
            .bind(Value::Text("héllo".to_owned()))
            .bind(Value::Blob(vec![0, 1, 255]));
        conn.execute(&insert).await.expect("insert");

        let rows = conn
            .fetch_all(&Sql::new(r#"SELECT "Id", "Name", "Data" FROM "Exec""#))
            .await
            .expect("select");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].integer("Id"), Some(7));
        assert_eq!(rows[0].text("Name"), Some("héllo"));
        assert_eq!(rows[0].get("Data"), Some(&Value::Blob(vec![0, 1, 255])));
    }

    /// Duplicate output column names must not collapse: `at(i)` is the
    /// i-th column, and by name the first match wins.
    async fn exercise_duplicate_columns(db: &Database) {
        let mut conn = db.acquire().await.expect("acquire");
        let rows = conn
            .fetch_all(&Sql::new(r#"SELECT 1 AS "x", 2 AS "x""#))
            .await
            .expect("duplicate alias select");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].at(0), Some(&Value::Integer(1)));
        assert_eq!(rows[0].at(1), Some(&Value::Integer(2)));
        assert_eq!(rows[0].get("x"), Some(&Value::Integer(1)));
        assert_eq!(rows[0].integer("x"), Some(1));
        assert_eq!(rows[0].names().collect::<Vec<_>>(), ["x", "x"]);

        conn.execute(&Sql::new(
            r#"CREATE TABLE "DupStar" ("Id" BIGINT PRIMARY KEY, "Name" TEXT)"#,
        ))
        .await
        .expect("create");
        conn.execute(&Sql::new(r#"INSERT INTO "DupStar" VALUES (1, 'star')"#))
            .await
            .expect("insert");
        let rows = conn
            .fetch_all(&Sql::new(r#"SELECT *, 99 AS "Id" FROM "DupStar""#))
            .await
            .expect("star plus duplicate select");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].names().collect::<Vec<_>>(), ["Id", "Name", "Id"]);
        assert_eq!(rows[0].at(0), Some(&Value::Integer(1)));
        assert_eq!(rows[0].text("Name"), Some("star"));
        assert_eq!(rows[0].at(2), Some(&Value::Integer(99)));
        assert_eq!(rows[0].get("Id"), Some(&Value::Integer(1)));
        assert_eq!(rows[0].integer("Id"), Some(1));
    }

    #[tokio::test]
    async fn sqlite_executes() {
        let db = Database::connect_in_memory().await.expect("sqlite");
        exercise(&db).await;
    }

    #[tokio::test]
    async fn sqlite_duplicate_columns() {
        let db = Database::connect_in_memory().await.expect("sqlite");
        exercise_duplicate_columns(&db).await;
    }

    #[tokio::test]
    async fn postgres_executes() {
        let Ok(url) = std::env::var("FERROFIN_TEST_DATABASE_URL") else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL probe");
            return;
        };
        let mut admin = PgConnection::connect(&url).await.expect("admin");
        let schema = format!("exec_{}", std::process::id());
        for statement in [
            format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"),
            format!("CREATE SCHEMA \"{schema}\""),
        ] {
            sqlx::query(AssertSqlSafe(statement))
                .execute(&mut admin)
                .await
                .expect("admin statement");
        }
        let db = Database::connect_postgres_in_schema(&url, &schema)
            .await
            .expect("postgres");
        exercise(&db).await;
        drop(db);
        sqlx::query(AssertSqlSafe(format!("DROP SCHEMA \"{schema}\" CASCADE")))
            .execute(&mut admin)
            .await
            .ok();
    }

    #[tokio::test]
    async fn postgres_duplicate_columns() {
        let Ok(url) = std::env::var("FERROFIN_TEST_DATABASE_URL") else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL probe");
            return;
        };
        let mut admin = PgConnection::connect(&url).await.expect("admin");
        let schema = format!("dup_{}", std::process::id());
        for statement in [
            format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"),
            format!("CREATE SCHEMA \"{schema}\""),
        ] {
            sqlx::query(AssertSqlSafe(statement))
                .execute(&mut admin)
                .await
                .expect("admin statement");
        }
        let db = Database::connect_postgres_in_schema(&url, &schema)
            .await
            .expect("postgres");
        exercise_duplicate_columns(&db).await;
        drop(db);
        sqlx::query(AssertSqlSafe(format!("DROP SCHEMA \"{schema}\" CASCADE")))
            .execute(&mut admin)
            .await
            .ok();
    }

    /// Reads the counter row inside `tx`.
    async fn counter(tx: &mut DbTransaction) -> i64 {
        let rows = tx
            .fetch_all(&Sql::new(r#"SELECT "Value" FROM "Counter" WHERE "Id" = 1"#))
            .await
            .expect("read counter");
        rows[0].integer("Value").expect("Value")
    }

    /// Writes the counter row inside `tx`.
    async fn set_counter(tx: &mut DbTransaction, value: i64) {
        let mut sql = Sql::new(r#"UPDATE "Counter" SET "Value" = ? WHERE "Id" = 1"#);
        sql.bind(Value::Integer(value));
        tx.execute(&sql).await.expect("write counter");
    }

    /// `PG-08`: on PostgreSQL, `begin_write` takes the writer advisory lock as
    /// the transaction's first statement, so two read-then-write transactions
    /// serialise. The second waits for the first to commit, then reads what the
    /// first wrote (no lost update); a rollback releases the lock as a commit
    /// does.
    #[tokio::test]
    async fn pg_08_begin_write_serializes_read_then_write() {
        let Ok(url) = std::env::var("FERROFIN_TEST_DATABASE_URL") else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
            return;
        };
        let schema = format!("pg08_{}", std::process::id());
        let mut admin = PgConnection::connect(&url).await.expect("admin");
        for statement in [
            format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"),
            format!("CREATE SCHEMA \"{schema}\""),
        ] {
            sqlx::query(AssertSqlSafe(statement))
                .execute(&mut admin)
                .await
                .expect("admin statement");
        }
        let first_db = Database::connect_postgres_in_schema(&url, &schema)
            .await
            .expect("postgres");
        // A second handle is a second pool, like a second pod on one database.
        let second_db = Database::connect_postgres_in_schema(&url, &schema)
            .await
            .expect("postgres");

        let mut conn = first_db.acquire().await.expect("acquire");
        conn.execute(&Sql::new(
            r#"CREATE TABLE "Counter" ("Id" BIGINT PRIMARY KEY, "Value" BIGINT NOT NULL)"#,
        ))
        .await
        .expect("create");
        conn.execute(&Sql::new(
            r#"INSERT INTO "Counter" ("Id", "Value") VALUES (1, 0)"#,
        ))
        .await
        .expect("seed");
        drop(conn);

        // The first read-then-write transaction holds the writer lock across
        // its read, as `BEGIN IMMEDIATE` holds SQLite's write lock.
        let mut first = first_db.begin_write().await.expect("first begins");
        assert_eq!(counter(&mut first).await, 0);

        let (started, started_rx) = tokio::sync::oneshot::channel();
        let mut second = tokio::spawn(async move {
            started.send(()).expect("started signal");
            let mut tx = second_db.begin_write().await.expect("second begins");
            let seen = counter(&mut tx).await;
            set_counter(&mut tx, seen + 1).await;
            tx.commit().await.expect("second commits");
            seen
        });
        started_rx.await.expect("second task started");

        // The lock is held, so the second `begin_write` cannot return: no
        // second writer runs beside the first (it would read 0 without it).
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(300), &mut second)
                .await
                .is_err(),
            "the second begin_write returned while the first held the writer lock"
        );

        set_counter(&mut first, 1).await;
        first.commit().await.expect("first commits");

        let seen_by_second = tokio::time::timeout(std::time::Duration::from_secs(30), second)
            .await
            .expect("the second finishes after the first commits")
            .expect("second task");
        assert_eq!(
            seen_by_second, 1,
            "the second read after the first committed"
        );

        let mut conn = first_db.acquire().await.expect("acquire");
        let rows = conn
            .fetch_all(&Sql::new(r#"SELECT "Value" FROM "Counter" WHERE "Id" = 1"#))
            .await
            .expect("read");
        assert_eq!(rows[0].integer("Value"), Some(2), "both increments landed");
        drop(conn);

        // A rollback releases the lock too: the next begin_write would hang
        // here if it did not.
        first_db
            .begin_write()
            .await
            .expect("third begins")
            .rollback()
            .await
            .expect("third rolls back");
        tokio::time::timeout(std::time::Duration::from_secs(30), first_db.begin_write())
            .await
            .expect("the rollback released the writer lock")
            .expect("fourth begins")
            .commit()
            .await
            .expect("fourth commits");

        drop(first_db);
        sqlx::query(AssertSqlSafe(format!("DROP SCHEMA \"{schema}\" CASCADE")))
            .execute(&mut admin)
            .await
            .ok();
    }
}
