//! The PostgreSQL boot integrity checks (`PG-06`).
//!
//! The SQLite boot runs `PRAGMA foreign_key_check` after the migration chain
//! ([`crate::database`]'s `foreign_key_check`) and refuses the database when it
//! reports rows. PostgreSQL enforces its foreign keys itself, so a healthy
//! database never holds a dangling row; this module is the same seatbelt for
//! the states that get past the enforcement: a restored dump, a session that
//! ran with `session_replication_role = replica`, a disabled constraint
//! trigger, or a constraint added `NOT VALID`.
//!
//! Three checks run on every PostgreSQL boot, after the migrations:
//!
//! - the live schema is the one this binary translates from the SQLite chain
//!   at head (a database written by another build is refused, not served);
//! - every constraint is validated (`convalidated`, no `NOT VALID` left);
//! - for every foreign key in the schema, read from `pg_constraint`, no
//!   referencing row is missing its referenced row. The violations are
//!   reported per `child → parent` table pair and counted, and the boot fails
//!   with the same [`crate::DbError::MigrationIntegrity`] the SQLite path uses.

use std::collections::BTreeMap;

use sqlx::{AssertSqlSafe, PgConnection, Row as _};

use crate::{Database, DbError, Result};

/// Runs every PostgreSQL integrity check on `conn`, whose `search_path`
/// names the application schema.
///
/// # Errors
/// [`DbError::PostgresIntegrity`] when the schema differs from this build's,
/// or a constraint is not validated; [`DbError::MigrationIntegrity`] when a
/// foreign key has dangling rows.
pub(crate) async fn check(conn: &mut PgConnection) -> Result<()> {
    check_schema(conn).await?;
    check_constraints_validated(conn).await?;
    check_foreign_keys(conn).await
}

/// Quotes an SQL identifier the way PostgreSQL does.
fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Refuses the database when any constraint in the schema was left
/// `NOT VALID`: PostgreSQL does not enforce it for the rows already there.
async fn check_constraints_validated(conn: &mut PgConnection) -> Result<()> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT r.relname, c.conname \
         FROM pg_constraint c \
         JOIN pg_class r ON r.oid = c.conrelid \
         JOIN pg_namespace n ON n.oid = r.relnamespace \
         WHERE n.nspname = current_schema() AND NOT c.convalidated \
         ORDER BY r.relname, c.conname",
    )
    .fetch_all(&mut *conn)
    .await?;
    if rows.is_empty() {
        return Ok(());
    }
    let listed = rows
        .iter()
        .map(|(table, constraint)| format!("{table}.{constraint}"))
        .collect::<Vec<_>>()
        .join(", ");
    Err(DbError::PostgresIntegrity {
        reason: format!(
            "{} constraint(s) are not validated (NOT VALID), so the rows already in the \
             database were never checked: {listed}",
            rows.len()
        ),
    })
}

/// One foreign key of the schema, with both sides' columns in key order.
struct ForeignKey {
    /// The child (referencing) table.
    child: String,
    /// The parent (referenced) table.
    parent: String,
    /// The referencing columns.
    from: Vec<String>,
    /// The referenced columns, paired with [`ForeignKey::from`].
    to: Vec<String>,
}

/// Counts, for every foreign key, the referencing rows with no referenced
/// row, and refuses the database when there are any.
async fn check_foreign_keys(conn: &mut PgConnection) -> Result<()> {
    let keys = read_foreign_keys(conn).await?;
    let mut per_table = BTreeMap::<String, i64>::new();
    for key in &keys {
        let dangling = dangling_rows(conn, key).await?;
        if dangling > 0 {
            *per_table
                .entry(format!("{} → {}", key.child, key.parent))
                .or_default() += dangling;
        }
    }
    let violations: i64 = per_table.values().sum();
    if violations == 0 {
        tracing::debug!(
            foreign_keys = keys.len(),
            "PostgreSQL foreign-key check passed"
        );
        return Ok(());
    }
    let tables = per_table
        .iter()
        .map(|(table, n)| format!("{table}: {n}"))
        .collect::<Vec<_>>()
        .join(", ");
    Err(DbError::MigrationIntegrity {
        violations: usize::try_from(violations).unwrap_or(usize::MAX),
        tables,
    })
}

/// Every foreign key of the current schema, from `pg_constraint`.
async fn read_foreign_keys(conn: &mut PgConnection) -> Result<Vec<ForeignKey>> {
    let rows = sqlx::query(
        "SELECT tc.relname AS child, rt.relname AS parent, \
                (SELECT array_agg(a.attname ORDER BY k.ord) FROM unnest(c.conkey) \
                   WITH ORDINALITY AS k(attnum, ord) \
                   JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum) AS from_cols, \
                (SELECT array_agg(a.attname ORDER BY k.ord) FROM unnest(c.confkey) \
                   WITH ORDINALITY AS k(attnum, ord) \
                   JOIN pg_attribute a ON a.attrelid = c.confrelid AND a.attnum = k.attnum) AS to_cols \
         FROM pg_constraint c \
         JOIN pg_class tc ON tc.oid = c.conrelid \
         JOIN pg_class rt ON rt.oid = c.confrelid \
         JOIN pg_namespace n ON n.oid = tc.relnamespace \
         WHERE c.contype = 'f' AND n.nspname = current_schema() \
         ORDER BY tc.relname, c.conname",
    )
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| ForeignKey {
            child: row.get("child"),
            parent: row.get("parent"),
            from: row.get("from_cols"),
            to: row.get("to_cols"),
        })
        .collect())
}

/// How many rows of `key`'s child table reference a parent that does not
/// exist. A row with a NULL in any referencing column is not a violation
/// (`MATCH SIMPLE`, PostgreSQL's and SQLite's default).
async fn dangling_rows(conn: &mut PgConnection, key: &ForeignKey) -> Result<i64> {
    let not_null = key
        .from
        .iter()
        .map(|column| format!("c.{} IS NOT NULL", quote(column)))
        .collect::<Vec<_>>()
        .join(" AND ");
    let matches = key
        .from
        .iter()
        .zip(&key.to)
        .map(|(from, to)| format!("p.{} = c.{}", quote(to), quote(from)))
        .collect::<Vec<_>>()
        .join(" AND ");
    let statement = format!(
        "SELECT count(*) FROM {} c WHERE {not_null} \
         AND NOT EXISTS (SELECT 1 FROM {} p WHERE {matches})",
        quote(&key.child),
        quote(&key.parent)
    );
    let count: i64 = sqlx::query_scalar(AssertSqlSafe(statement))
        .fetch_one(&mut *conn)
        .await?;
    Ok(count)
}

/// Refuses the database when what PostgreSQL reports for the schema differs
/// from the translation of the SQLite chain at head this binary carries: the
/// same model comparison the `pg_schema_conformance` test pins.
async fn check_schema(conn: &mut PgConnection) -> Result<()> {
    let sqlite = Database::connect_in_memory().await?;
    // Boxed: `run_migrations` dispatches back to the PostgreSQL path on a
    // PostgreSQL handle, which this in-memory SQLite one is not, and the
    // compiler cannot know (the same indirection the baseline uses).
    Box::pin(sqlite.run_migrations()).await?;
    let expected = crate::pg_schema::read_sqlite(sqlite.pool()).await?;
    let schema: String = sqlx::query_scalar("SELECT current_schema()")
        .fetch_one(&mut *conn)
        .await?;
    let mut actual = crate::pg_schema::read_postgres(conn, &schema).await?;
    // sqlx's own bookkeeping table is not part of the translated model.
    actual.tables.remove("_sqlx_migrations");

    let mut problems = Vec::new();
    for (name, table) in &expected.tables {
        let Some(found) = actual.tables.get(name) else {
            problems.push(format!("table {name} is missing"));
            continue;
        };
        if found.columns != table.columns {
            problems.push(format!("table {name}: columns differ"));
        }
        if found.foreign_keys != table.foreign_keys {
            problems.push(format!("table {name}: foreign keys differ"));
        }
        if found.uniques != table.uniques {
            problems.push(format!("table {name}: unique constraints differ"));
        }
        if found.checks.len() != table.checks.len() {
            // PostgreSQL deparses a CHECK (`IN` becomes `= ANY (ARRAY[...])`),
            // so only the count compares; `Table`'s own equality does the same.
            problems.push(format!("table {name}: check constraints differ"));
        }
    }
    for name in actual
        .tables
        .keys()
        .filter(|name| !expected.tables.contains_key(*name))
    {
        problems.push(format!("table {name} is not in this build's schema"));
    }
    let expected_indexes = comparable_indexes(&expected);
    let actual_indexes = comparable_indexes(&actual);
    for (name, definition) in &expected_indexes {
        match actual_indexes.get(name) {
            None => problems.push(format!("index {name} is missing")),
            Some(found) => {
                if found != definition {
                    problems.push(format!("index {name} is not the expected one"));
                }
            }
        }
    }
    for name in actual_indexes
        .keys()
        .filter(|name| !expected_indexes.contains_key(*name))
    {
        problems.push(format!("index {name} is not in this build's schema"));
    }
    if problems.is_empty() {
        return Ok(());
    }
    let shown = problems
        .iter()
        .take(10)
        .cloned()
        .collect::<Vec<_>>()
        .join("; ");
    let more = problems.len().saturating_sub(10);
    let suffix = if more > 0 {
        format!("; and {more} more")
    } else {
        String::new()
    };
    Err(DbError::PostgresIntegrity {
        reason: format!(
            "the database schema is not the one this build expects ({} difference(s)): \
             {shown}{suffix}",
            problems.len()
        ),
    })
}

/// The indexes that compare across backends: name -> (table, normalised
/// definition, unique).
fn comparable_indexes(
    schema: &crate::pg_schema::Schema,
) -> BTreeMap<String, (String, String, bool)> {
    schema
        .indexes
        .iter()
        .map(|(name, index)| {
            (
                name.clone(),
                (
                    index.table.clone(),
                    crate::pg_schema::normalize_definition(&index.definition),
                    index.unique,
                ),
            )
        })
        .collect()
}
