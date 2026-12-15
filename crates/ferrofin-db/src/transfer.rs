//! Row transfer between SQLite and PostgreSQL, with a lossless value domain
//! (RT-01, RT-02, RT-06).
//!
//! The PostgreSQL schema is translated from the SQLite one (see
//! [`crate::pg_schema`]), so both sides have the same table and column names.
//! This module copies rows through a canonical [`Value`] model and refuses
//! anything it cannot store losslessly: a value's SQLite storage class must map
//! to the PostgreSQL column type one-to-one, so reading the copy back gives the
//! same storage class. A conversion that would change it (a `REAL` in a
//! `bigint` column, text in a `bytea` column) is an error naming the table and
//! column, never a silent cast.

use sqlx::{AssertSqlSafe, PgConnection, QueryBuilder, Row, SqlitePool, TypeInfo};
use sqlx::{Postgres, Sqlite};

use crate::pg_schema::quote_ident;

/// A cell in the canonical model: SQLite's five storage classes.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// SQL NULL.
    Null,
    /// An integer.
    Integer(i64),
    /// A floating-point number.
    Real(f64),
    /// UTF-8 text.
    Text(String),
    /// Bytes.
    Blob(Vec<u8>),
}

impl Value {
    /// A short name for the error message.
    fn kind(&self) -> &'static str {
        match self {
            Self::Null => "NULL",
            Self::Integer(_) => "INTEGER",
            Self::Real(_) => "REAL",
            Self::Text(_) => "TEXT",
            Self::Blob(_) => "BLOB",
        }
    }
}

/// Why a row could not be transferred.
#[derive(Debug, thiserror::Error)]
pub enum TransferError {
    /// A database error.
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
    /// A value cannot be stored in the target column without changing its
    /// storage class.
    #[error("table `{table}` column `{column}`: cannot store {value} in {target}")]
    Unrepresentable {
        /// The table.
        table: String,
        /// The column.
        column: String,
        /// The value's SQLite storage class.
        value: &'static str,
        /// The PostgreSQL type.
        target: String,
    },
    /// SQLite reported a storage class the model does not know.
    #[error("SQLite returned storage class `{0}`, which is not supported")]
    StorageClass(String),
    /// The schema has no such table.
    #[error("table `{table}` is not in the schema")]
    MissingTable {
        /// The table.
        table: String,
    },
}

/// Reads one SQLite row into the canonical model.
///
/// # Errors
/// A database error, or an unknown storage class.
pub fn sqlite_row_values(
    row: &sqlx::sqlite::SqliteRow,
    columns: usize,
) -> Result<Vec<Value>, TransferError> {
    use sqlx::ValueRef;
    let mut values = Vec::with_capacity(columns);
    for i in 0..columns {
        let raw = row.try_get_raw(i)?;
        if raw.is_null() {
            values.push(Value::Null);
            continue;
        }
        let name = raw.type_info().name().to_owned();
        values.push(match name.as_str() {
            "INTEGER" | "INT" | "BIGINT" => Value::Integer(row.try_get::<i64, _>(i)?),
            "REAL" | "DOUBLE" | "FLOAT" => Value::Real(row.try_get::<f64, _>(i)?),
            "TEXT" | "VARCHAR" => Value::Text(row.try_get::<String, _>(i)?),
            "BLOB" => Value::Blob(row.try_get::<Vec<u8>, _>(i)?),
            other => return Err(TransferError::StorageClass(other.to_owned())),
        });
    }
    Ok(values)
}

/// Encodes a value with its tag and length, so no two rows encode the same.
fn encode(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Null => out.push(0),
        Value::Integer(i) => {
            out.push(1);
            out.extend_from_slice(&i.to_le_bytes());
        }
        Value::Real(f) => {
            out.push(2);
            out.extend_from_slice(&f.to_bits().to_le_bytes());
        }
        Value::Text(s) => {
            out.push(3);
            out.extend_from_slice(&(s.len() as u64).to_le_bytes());
            out.extend_from_slice(s.as_bytes());
        }
        Value::Blob(b) => {
            out.push(4);
            out.extend_from_slice(&(b.len() as u64).to_le_bytes());
            out.extend_from_slice(b);
        }
    }
}

/// A row's canonical bytes.
#[must_use]
pub fn row_bytes(values: &[Value]) -> Vec<u8> {
    let mut out = Vec::new();
    for value in values {
        encode(value, &mut out);
    }
    out
}

/// A table's digest: rows encoded, sorted and hashed, so insertion order does
/// not matter. Order-sensitive tables get their own digest when PG-09 lands.
#[must_use]
pub fn table_digest(rows: &[Vec<Value>]) -> String {
    use sha2::{Digest, Sha256};
    let mut encoded: Vec<Vec<u8>> = rows.iter().map(|row| row_bytes(row)).collect();
    encoded.sort_unstable();
    let mut hasher = Sha256::new();
    hasher.update((encoded.len() as u64).to_le_bytes());
    for row in encoded {
        hasher.update((row.len() as u64).to_le_bytes());
        hasher.update(&row);
    }
    crate::pg_schema::hex_bytes(&hasher.finalize())
}

/// Rows read from the source at a time. Peak memory in a table copy is
/// O(chunk), not O(table): the source `DbExec` seam (and sqlx here) offers no
/// cursor to `ferrofin-db`, so each chunk is its own `LIMIT` query.
const TRANSFER_CHUNK_ROWS: usize = 512;

/// Rows in one multi-row `INSERT`: the largest power of two whose bind count
/// (`rows * columns`, the worst case of one bind per non-NULL value) fits
/// [`crate::BATCH_BIND_CHUNK`]. That budget sits far under both backends'
/// ceilings (SQLite 32,766 variables, PostgreSQL 65,535 parameters), and a
/// power of two keeps a statement's text — and its cached plan — to a handful
/// of shapes per column count, the discipline `PADDED_LIST_MAX` applies to
/// reads. A table wider than the budget still inserts one row at a time.
fn rows_per_insert(columns: usize) -> usize {
    let by_budget = (crate::BATCH_BIND_CHUNK / columns.max(1)).max(1);
    1_usize << by_budget.ilog2()
}

/// Whether `table` was created `WITHOUT ROWID` (it has no `rowid` to key a
/// chunked read on), from its `CREATE TABLE` text in `sqlite_master`.
async fn sqlite_table_is_without_rowid(
    pool: &SqlitePool,
    table: &str,
) -> Result<bool, TransferError> {
    let sql: Option<Option<String>> =
        sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?")
            .bind(table)
            .fetch_optional(pool)
            .await?;
    Ok(sql
        .flatten()
        .is_some_and(|text| text.to_ascii_uppercase().contains("WITHOUT ROWID")))
}

/// Inserts one read chunk into PostgreSQL, `rows_per_insert` rows per
/// statement. A lossy value refuses its whole batch before it executes (in
/// the caller's transaction the earlier batches roll back with it, as the
/// per-row inserts did).
async fn insert_chunk_to_postgres(
    to: &mut PgConnection,
    table: &str,
    column_names: &str,
    columns: &[(&str, &str)],
    chunk: &[Vec<Value>],
) -> Result<(), TransferError> {
    for batch in chunk.chunks(rows_per_insert(columns.len())) {
        let mut query =
            QueryBuilder::<Postgres>::new(format!("INSERT INTO {} (", quote_ident(table)));
        query.push(column_names);
        query.push(") VALUES ");
        for (r, values) in batch.iter().enumerate() {
            if r > 0 {
                query.push(", ");
            }
            query.push("(");
            for (i, (value, (column, pg_type))) in values.iter().zip(columns).enumerate() {
                if i > 0 {
                    query.push(", ");
                }
                bind_postgres(&mut query, value, column, pg_type, table)?;
            }
            query.push(")");
        }
        query.build().execute(&mut *to).await?;
    }
    Ok(())
}

/// Copies `table` from SQLite to PostgreSQL, one column at a time with its
/// target type. `columns` is `(name, PostgreSQL type)`.
///
/// The source is read in chunks of [`TRANSFER_CHUNK_ROWS`]: a `rowid` keyset
/// (`WHERE rowid > ? ORDER BY rowid`) on a rowid table, which walks the
/// `rowid` B-tree once in order, and `LIMIT`/`OFFSET` ordered by every
/// column on a `WITHOUT ROWID` table — a total order there, whose ties are
/// rows identical in every selected column, so no row is skipped or repeated
/// across chunks.
///
/// # Errors
/// A database error, or a value the target column cannot hold losslessly.
pub async fn copy_table_to_postgres(
    from: &SqlitePool,
    to: &mut PgConnection,
    table: &str,
    columns: &[(&str, &str)],
) -> Result<u64, TransferError> {
    let names: Vec<String> = columns.iter().map(|(c, _)| quote_ident(c)).collect();
    let column_names = names.join(", ");
    // Bound once per copy; 512 cannot overflow an i64.
    let limit = i64::try_from(TRANSFER_CHUNK_ROWS).unwrap_or(i64::MAX);
    let without_rowid = sqlite_table_is_without_rowid(from, table).await?;

    let mut copied = 0u64;
    let mut last_rowid: Option<i64> = None;
    let mut offset: i64 = 0;
    loop {
        let rows = if without_rowid {
            let select = format!(
                "SELECT {column_names} FROM {} ORDER BY {column_names} LIMIT ? OFFSET ?",
                quote_ident(table)
            );
            sqlx::query(AssertSqlSafe(select))
                .bind(limit)
                .bind(offset)
                .fetch_all(from)
                .await?
        } else if let Some(last) = last_rowid {
            let select = format!(
                "SELECT {column_names}, rowid FROM {} \
                     WHERE rowid > ? ORDER BY rowid LIMIT ?",
                quote_ident(table)
            );
            sqlx::query(AssertSqlSafe(select))
                .bind(last)
                .bind(limit)
                .fetch_all(from)
                .await?
        } else {
            let select = format!(
                "SELECT {column_names}, rowid FROM {} ORDER BY rowid LIMIT ?",
                quote_ident(table)
            );
            sqlx::query(AssertSqlSafe(select))
                .bind(limit)
                .fetch_all(from)
                .await?
        };
        if rows.is_empty() {
            break;
        }
        let chunk_len = rows.len();
        if !without_rowid && let Some(last_row) = rows.last() {
            last_rowid = Some(last_row.try_get::<i64, _>(columns.len())?);
        }
        let chunk: Vec<Vec<Value>> = rows
            .iter()
            .map(|row| sqlite_row_values(row, columns.len()))
            .collect::<Result<Vec<_>, _>>()?;
        // Free the raw chunk before building the insert statements.
        drop(rows);
        insert_chunk_to_postgres(to, table, &column_names, columns, &chunk).await?;
        copied += u64::try_from(chunk_len).unwrap_or(u64::MAX);
        offset += limit;
        if chunk_len < TRANSFER_CHUNK_ROWS {
            break;
        }
    }
    Ok(copied)
}

/// Binds one value for a PostgreSQL column, refusing a lossy conversion.
fn bind_postgres(
    query: &mut QueryBuilder<Postgres>,
    value: &Value,
    column: &str,
    pg_type: &str,
    table: &str,
) -> Result<(), TransferError> {
    let unrepresentable = || TransferError::Unrepresentable {
        table: table.to_owned(),
        column: column.to_owned(),
        value: value.kind(),
        target: pg_type.to_owned(),
    };
    match (value, pg_type) {
        (Value::Null, _) => {
            query.push("NULL::");
            query.push(pg_type);
        }
        (Value::Integer(i), "bigint") => {
            query.push_bind(*i).push("::bigint");
        }
        (Value::Real(f), "double precision") => {
            query.push_bind(*f).push("::double precision");
        }
        (Value::Text(s), "text") => {
            query.push_bind(s.clone()).push("::text");
        }
        (Value::Blob(b), "bytea") => {
            query.push_bind(b.clone()).push("::bytea");
        }
        _ => return Err(unrepresentable()),
    }
    Ok(())
}

/// Copies `table` from PostgreSQL to SQLite, preserving each value's storage
/// class. `columns` is `(name, PostgreSQL type)`.
///
/// # Errors
/// A database error, or a value the SQLite side cannot represent.
pub async fn copy_table_to_sqlite(
    from: &mut PgConnection,
    to: &SqlitePool,
    table: &str,
    columns: &[(&str, &str)],
) -> Result<u64, TransferError> {
    let names: Vec<String> = columns.iter().map(|(c, _)| quote_ident(c)).collect();
    let column_names = names.join(", ");
    // Bound once per copy; 512 cannot overflow an i64.
    let limit = i64::try_from(TRANSFER_CHUNK_ROWS).unwrap_or(i64::MAX);

    let mut copied = 0u64;
    let mut offset: i64 = 0;
    loop {
        // `ctid` gives PostgreSQL its physical row order — the stable total
        // order a `LIMIT`/`OFFSET` walk needs (ctids are unique per row).
        let select = format!(
            "SELECT {column_names} FROM {} ORDER BY ctid LIMIT $1 OFFSET $2",
            quote_ident(table)
        );
        let rows = sqlx::query(AssertSqlSafe(select))
            .bind(limit)
            .bind(offset)
            .fetch_all(&mut *from)
            .await?;
        if rows.is_empty() {
            break;
        }
        let chunk_len = rows.len();
        let mut chunk: Vec<Vec<Value>> = Vec::with_capacity(chunk_len);
        for row in &rows {
            let mut values = Vec::with_capacity(columns.len());
            for (i, (_, pg_type)) in columns.iter().enumerate() {
                values.push(read_postgres(row, i, pg_type)?);
            }
            chunk.push(values);
        }
        // Free the raw chunk before building the insert statements.
        drop(rows);
        insert_chunk_to_sqlite(to, table, &column_names, columns.len(), &chunk).await?;
        copied += u64::try_from(chunk_len).unwrap_or(u64::MAX);
        offset += limit;
        if chunk_len < TRANSFER_CHUNK_ROWS {
            break;
        }
    }
    Ok(copied)
}

/// Inserts one read chunk into SQLite, `rows_per_insert` rows per statement.
async fn insert_chunk_to_sqlite(
    to: &SqlitePool,
    table: &str,
    column_names: &str,
    columns: usize,
    chunk: &[Vec<Value>],
) -> Result<(), TransferError> {
    for batch in chunk.chunks(rows_per_insert(columns)) {
        let mut query =
            QueryBuilder::<Sqlite>::new(format!("INSERT INTO {} (", quote_ident(table)));
        query.push(column_names);
        query.push(") VALUES ");
        for (r, values) in batch.iter().enumerate() {
            if r > 0 {
                query.push(", ");
            }
            query.push("(");
            for (i, value) in values.iter().enumerate() {
                if i > 0 {
                    query.push(", ");
                }
                match value {
                    Value::Null => query.push("NULL"),
                    Value::Integer(v) => query.push_bind(*v),
                    Value::Real(v) => query.push_bind(*v),
                    Value::Text(v) => query.push_bind(v.clone()),
                    Value::Blob(v) => query.push_bind(v.clone()),
                };
            }
            query.push(")");
        }
        query.build().execute(to).await?;
    }
    Ok(())
}

/// Reads one PostgreSQL row into the canonical model, `types` being each
/// column's PostgreSQL type in order ([`copy_table_to_sqlite`] reads the same
/// way).
///
/// # Errors
/// A database error, or a column type the model does not know.
pub fn postgres_row_values(
    row: &sqlx::postgres::PgRow,
    types: &[&str],
) -> Result<Vec<Value>, TransferError> {
    types
        .iter()
        .enumerate()
        .map(|(index, pg_type)| read_postgres(row, index, pg_type))
        .collect()
}

/// Reads one PostgreSQL column into the canonical model, by its declared type.
fn read_postgres(
    row: &sqlx::postgres::PgRow,
    index: usize,
    pg_type: &str,
) -> Result<Value, TransferError> {
    Ok(match pg_type {
        "bigint" => row
            .try_get::<Option<i64>, _>(index)?
            .map_or(Value::Null, Value::Integer),
        "double precision" => row
            .try_get::<Option<f64>, _>(index)?
            .map_or(Value::Null, Value::Real),
        "text" => row
            .try_get::<Option<String>, _>(index)?
            .map_or(Value::Null, Value::Text),
        "bytea" => row
            .try_get::<Option<Vec<u8>>, _>(index)?
            .map_or(Value::Null, Value::Blob),
        other => return Err(TransferError::StorageClass(other.to_owned())),
    })
}

/// The `sqlite_sequence` high-water marks (table -> last id), empty when the
/// database has no `AUTOINCREMENT` table.
///
/// # Errors
/// Propagates a sqlx error from the query.
pub async fn sqlite_sequences(
    pool: &SqlitePool,
) -> Result<std::collections::BTreeMap<String, i64>, sqlx::Error> {
    let exists: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'sqlite_sequence'",
    )
    .fetch_one(pool)
    .await?;
    if exists == 0 {
        return Ok(std::collections::BTreeMap::new());
    }
    let rows: Vec<(String, i64)> =
        sqlx::query_as("SELECT name, seq FROM sqlite_sequence ORDER BY name")
            .fetch_all(pool)
            .await?;
    Ok(rows.into_iter().collect())
}

/// Sets every PostgreSQL identity sequence to the larger of the SQLite
/// high-water mark for its table and the column's maximum, so a later insert
/// never reuses an id SQLite had already handed out (PG-17).
///
/// # Errors
/// Propagates a sqlx error from the statements.
pub async fn set_postgres_sequences(
    conn: &mut PgConnection,
    schema: &crate::pg_schema::Schema,
    high_water: &std::collections::BTreeMap<String, i64>,
) -> Result<(), sqlx::Error> {
    for (table, shape) in &schema.tables {
        for (name, column) in &shape.columns {
            if !column.identity {
                continue;
            }
            // `setval` rejects 0: an empty table whose high-water mark is 0 is
            // `setval(1, is_called => false)`, whose next value is 1.
            let statement = format!(
                "WITH m AS (SELECT max({}) AS v FROM {}), \
                      s AS (SELECT GREATEST(COALESCE((SELECT v FROM m), 0), COALESCE($3::bigint, 0)) AS v) \
                 SELECT setval( \
                   pg_get_serial_sequence($1, $2)::regclass, \
                   GREATEST((SELECT v FROM s), 1), \
                   (SELECT v FROM s) > 0)",
                quote_ident(name),
                quote_ident(table)
            );
            sqlx::query(AssertSqlSafe(statement))
                .bind(quote_ident(table))
                .bind(name)
                .bind(high_water.get(table).copied())
                .execute(&mut *conn)
                .await?;
        }
    }
    Ok(())
}

/// The `last_value` of every PostgreSQL identity sequence (table -> value),
/// the carrier a round trip reads back (PG-17).
///
/// # Errors
/// Propagates a sqlx error from the queries.
pub async fn postgres_sequences(
    conn: &mut PgConnection,
    schema: &crate::pg_schema::Schema,
) -> Result<std::collections::BTreeMap<String, i64>, sqlx::Error> {
    let mut out = std::collections::BTreeMap::new();
    for (table, shape) in &schema.tables {
        for (name, column) in &shape.columns {
            if !column.identity {
                continue;
            }
            let sequence: Option<String> =
                sqlx::query_scalar("SELECT pg_get_serial_sequence($1, $2)")
                    .bind(quote_ident(table))
                    .bind(name)
                    .fetch_one(&mut *conn)
                    .await?;
            let Some(sequence) = sequence else {
                continue;
            };
            // `is_called = false` means the next value is `last_value` itself,
            // so the high-water mark it carries is one less (0 for setval(1, false)).
            let last: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT (CASE WHEN is_called THEN last_value ELSE last_value - 1 END)::bigint \
                 FROM {sequence}"
            )))
            .fetch_one(&mut *conn)
            .await?;
            out.insert(table.clone(), last);
        }
    }
    Ok(out)
}

/// Writes `sqlite_sequence` high-water marks back, updating an existing row and
/// inserting a missing one (PG-17).
///
/// # Errors
/// Propagates a sqlx error from the statements.
pub async fn restore_sqlite_sequences(
    pool: &SqlitePool,
    sequences: &std::collections::BTreeMap<String, i64>,
) -> Result<(), sqlx::Error> {
    let exists: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'sqlite_sequence'",
    )
    .fetch_one(pool)
    .await?;
    if exists == 0 {
        return Ok(());
    }
    // Only AUTOINCREMENT tables have a sqlx_sequence row: an identity sequence
    // of a plain rowid table is inert there, and restoring it would add a row
    // SQLite never had.
    let autoincrement: std::collections::BTreeSet<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND sql LIKE '%AUTOINCREMENT%'",
    )
    .fetch_all(pool)
    .await?
    .into_iter()
    .collect();
    for (table, seq) in sequences {
        if !autoincrement.contains(table) {
            continue;
        }
        let updated = sqlx::query("UPDATE sqlite_sequence SET seq = ? WHERE name = ?")
            .bind(seq)
            .bind(table)
            .execute(pool)
            .await?
            .rows_affected();
        if updated == 0 {
            sqlx::query("INSERT INTO sqlite_sequence(name, seq) VALUES (?, ?)")
                .bind(table)
                .bind(seq)
                .execute(pool)
                .await?;
        }
    }
    Ok(())
}

/// What a whole-database copy moved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CopyReport {
    /// Tables copied.
    pub tables: usize,
    /// Rows copied.
    pub rows: u64,
}

/// Copies a whole SQLite database into an empty PostgreSQL schema: tables,
/// rows, sequence high-water marks, then foreign keys and indexes.
///
/// The caller owns the transaction (and the emptiness check) so a failed copy
/// can be rolled back.
///
/// # Errors
/// A database error, or a value the target column cannot hold losslessly.
pub async fn copy_all_to_postgres(
    from: &SqlitePool,
    to: &mut PgConnection,
) -> Result<CopyReport, TransferError> {
    let schema = crate::pg_schema::read_sqlite(from).await?;
    let high_water = sqlite_sequences(from).await?;
    for statement in crate::pg_schema::translate_functions() {
        sqlx::query(AssertSqlSafe(statement))
            .execute(&mut *to)
            .await?;
    }
    for statement in crate::pg_schema::translate_tables(&schema) {
        sqlx::query(AssertSqlSafe(statement))
            .execute(&mut *to)
            .await?;
    }
    let mut report = CopyReport { tables: 0, rows: 0 };
    for (table, shape) in &schema.tables {
        let columns: Vec<(&str, &str)> = shape
            .columns
            .iter()
            .map(|(name, column)| (name.as_str(), column.pg_type.as_str()))
            .collect();
        report.rows += copy_table_to_postgres(from, to, table, &columns).await?;
        report.tables += 1;
    }
    set_postgres_sequences(to, &schema, &high_water).await?;
    for statement in crate::pg_schema::translate_foreign_keys(&schema)
        .into_iter()
        .chain(crate::pg_schema::translate_indexes(&schema))
    {
        sqlx::query(AssertSqlSafe(statement))
            .execute(&mut *to)
            .await?;
    }
    Ok(report)
}

/// The tables a freshly migrated SQLite chain holds rows in: the
/// placeholder item (`0001_initial`), and `FerrofinMeta`'s
/// `item_id_derivation` (`0009_hermit_additive_objects`, renamed by `0014`)
/// and `SchemaCompatLevel` (`0061_schema_compat_level`). Every other
/// migration `INSERT` copies rows between its own rebuild tables or reads
/// rows a prior table already holds, so a fresh chain seeds nothing else —
/// verified by dumping each table of a database migrated to head. Extend
/// this list beside any migration that starts seeding a table.
const SEEDED_TABLES: [&str; 2] = ["BaseItems", "FerrofinMeta"];

/// Copies just the seed rows of [`SEEDED_TABLES`] from SQLite to a
/// PostgreSQL schema that already holds the translated tables.
///
/// The production baseline gets these rows from [`copy_all_to_postgres`];
/// a schema built by applying `translate` DDL alone (the test harnesses)
/// starts empty, so a row referencing the placeholder item fails its
/// foreign key there. Copying from the migrated SQLite side keeps the
/// seeded state from drifting from the chain. The seeded rows are
/// self-consistent under the already-created foreign keys (the
/// placeholder's parent/owner references are NULL), and neither seeded
/// table has a sequence to restore.
///
/// # Errors
/// A database error, a value the target column cannot hold losslessly, or
/// a seeded table missing from the SQLite schema.
pub async fn copy_seeded_tables_to_postgres(
    from: &SqlitePool,
    to: &mut PgConnection,
) -> Result<CopyReport, TransferError> {
    let schema = crate::pg_schema::read_sqlite(from).await?;
    let mut report = CopyReport { tables: 0, rows: 0 };
    for table in SEEDED_TABLES {
        let shape = schema
            .tables
            .get(table)
            .ok_or_else(|| TransferError::MissingTable {
                table: table.to_owned(),
            })?;
        let columns: Vec<(&str, &str)> = shape
            .columns
            .iter()
            .map(|(name, column)| (name.as_str(), column.pg_type.as_str()))
            .collect();
        report.rows += copy_table_to_postgres(from, to, table, &columns).await?;
        report.tables += 1;
    }
    Ok(report)
}

/// Copies a whole PostgreSQL schema into an empty SQLite database of the same
/// shape, restoring the `AUTOINCREMENT` high-water marks from the sequences.
///
/// The target must already hold the schema (a migrated Ferrofin database) with
/// no rows.
///
/// # Errors
/// A database error, or a value the SQLite side cannot represent.
pub async fn copy_all_to_sqlite(
    from: &mut PgConnection,
    to: &SqlitePool,
) -> Result<CopyReport, TransferError> {
    let schema = crate::pg_schema::read_sqlite(to).await?;
    let mut report = CopyReport { tables: 0, rows: 0 };
    for (table, shape) in &schema.tables {
        let columns: Vec<(&str, &str)> = shape
            .columns
            .iter()
            .map(|(name, column)| (name.as_str(), column.pg_type.as_str()))
            .collect();
        report.rows += copy_table_to_sqlite(from, to, table, &columns).await?;
        report.tables += 1;
    }
    let sequences = postgres_sequences(from, &schema).await?;
    restore_sqlite_sequences(to, &sequences).await?;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One statement binds at most the budget, in a power-of-two row count,
    /// however wide the table — and a table wider than the budget still gets
    /// one row per statement.
    #[test]
    fn rows_per_insert_fits_the_bind_budget_in_powers_of_two() {
        assert_eq!(rows_per_insert(1), 256);
        assert_eq!(rows_per_insert(5), 64);
        assert_eq!(rows_per_insert(crate::BATCH_BIND_CHUNK), 1);
        assert_eq!(rows_per_insert(crate::BATCH_BIND_CHUNK + 1), 1);
        for columns in 1..=crate::BATCH_BIND_CHUNK {
            let rows = rows_per_insert(columns);
            assert!(rows.is_power_of_two(), "columns {columns}: {rows} rows");
            assert!(
                rows * columns <= crate::BATCH_BIND_CHUNK,
                "columns {columns}: {rows} rows over the bind budget"
            );
        }
    }
}
