//! Translated deltas between two versions of the SQLite chain (`PG-05`).
//!
//! A PostgreSQL database records one baseline version in `_sqlx_migrations`
//! ([`crate::postgres_migrations`]). When this build's chain is longer than the
//! recorded version, each missing migration is applied as the structural
//! difference between the translation of the chain before it and after it, in
//! order, inside the caller's one transaction.
//!
//! Every step converges **what PostgreSQL reports** onto the target model
//! rather than trusting the version row's translation: converging is
//! idempotent, it repairs a schema an interrupted translation left behind, and
//! a translator change between two builds cannot hide a difference. What it
//! does:
//!
//! - a table that only gained columns is altered in place (`ADD COLUMN`,
//!   `SET`/`DROP DEFAULT`, `SET`/`DROP NOT NULL`, identity changes);
//! - a table whose columns changed in any other way (a dropped column, a type
//!   change, a primary-key change) is rebuilt: the target shape is created
//!   under a temporary name, the columns both shapes share are copied, the old
//!   table is dropped and the new one renamed, exactly as SQLite's own
//!   table-rebuild migrations do;
//! - a table that disappeared while one with identical columns appeared is a
//!   rename, so its rows survive;
//! - unique constraints, `CHECK`s, indexes and foreign keys are reconciled
//!   afterwards by comparing the live catalog with the target model.
//!
//! Only the schema is carried. A migration that changes rows without changing
//! the schema (a repair, a seed) has an empty structural delta, and its
//! SQLite-specific SQL is not replayed on PostgreSQL; that is the same
//! statement-by-statement gap `PG-04` covers for the runtime queries.

use std::collections::{BTreeMap, BTreeSet};

use sqlx::{AssertSqlSafe, PgConnection, Row};

use crate::Result;
use crate::pg_schema::{
    Column, Schema, Table, column_definition, normalize_definition, quote_ident, shorten,
    translate_functions, translate_tables,
};

/// Converges the live schema of the connection's current schema onto `target`.
///
/// The caller owns the transaction, so a failure leaves the database at the
/// version it started from.
///
/// # Errors
/// A database error, or [`DbError::PostgresMigration`] when a difference
/// cannot be expressed as an upgrade.
pub(crate) async fn converge(conn: &mut PgConnection, target: &Schema) -> Result<()> {
    // `CREATE OR REPLACE`, so this is idempotent; a translation change to a
    // function is carried by the same upgrade as the schema that uses it.
    for statement in translate_functions() {
        execute(conn, &statement).await?;
    }

    let mut live = live_schema(conn).await?;

    // Renames first: everything after this sees the target's table names.
    let renames = detect_renames(&live, target);
    if !renames.is_empty() {
        for (old, new) in &renames {
            execute(
                conn,
                &format!(
                    "ALTER TABLE {} RENAME TO {}",
                    quote_ident(old),
                    quote_ident(new)
                ),
            )
            .await?;
        }
        live = live_schema(conn).await?;
    }

    // Tables the target no longer has. `CASCADE` drops foreign keys other
    // tables held on them; they are re-added below if the target still wants
    // them.
    let dropped: Vec<String> = live
        .tables
        .keys()
        .filter(|name| !target.tables.contains_key(*name))
        .cloned()
        .collect();
    for name in &dropped {
        execute(
            conn,
            &format!("DROP TABLE IF EXISTS {} CASCADE", quote_ident(name)),
        )
        .await?;
        live.tables.remove(name);
    }

    for (name, target_table) in &target.tables {
        match live.tables.get(name) {
            None => create_table(conn, name, target_table).await?,
            Some(live_table) => {
                if needs_rebuild(live_table, target_table) {
                    rebuild_table(conn, name, live_table, target_table).await?;
                } else {
                    alter_table(conn, name, live_table, target_table).await?;
                }
            }
        }
    }

    // The table work above changed constraints and indexes: reconcile them
    // from a fresh catalog read.
    let live = live_schema(conn).await?;
    reconcile_indexes(conn, &live, target).await?;
    reconcile_foreign_keys(conn, target).await?;

    // A rebuilt or newly identity column starts its sequence at 1; move it
    // past the ids the rows already carry (`PG-17`).
    crate::transfer::set_postgres_sequences(conn, target, &BTreeMap::new()).await?;
    Ok(())
}

/// Runs one statement, naming it when it fails.
async fn execute(conn: &mut PgConnection, statement: &str) -> Result<()> {
    sqlx::query(AssertSqlSafe(statement.to_owned()))
        .execute(&mut *conn)
        .await
        .map_err(|error| crate::DbError::PostgresMigration {
            reason: format!("`{statement}` failed: {error}"),
        })?;
    Ok(())
}

/// The schema PostgreSQL reports for the connection's current schema, without
/// sqlx's own bookkeeping table.
async fn live_schema(conn: &mut PgConnection) -> Result<Schema> {
    let schema: String = sqlx::query_scalar("SELECT current_schema()")
        .fetch_one(&mut *conn)
        .await?;
    let mut model = crate::pg_schema::read_postgres(conn, &schema).await?;
    model.tables.remove("_sqlx_migrations");
    Ok(model)
}

/// Tables that only changed name: absent from the target under their old name,
/// while a table absent from the live schema has exactly the same columns.
///
/// The column map (types, nullability, defaults, primary key, identity) is a
/// strong fingerprint, and a false pair would still move rows into a table of
/// the same shape instead of dropping them.
fn detect_renames(live: &Schema, target: &Schema) -> Vec<(String, String)> {
    let mut claimed: BTreeSet<String> = BTreeSet::new();
    let mut renames = Vec::new();
    for (old_name, old_table) in &live.tables {
        if target.tables.contains_key(old_name) {
            continue;
        }
        let found = target.tables.iter().find(|(new_name, new_table)| {
            !live.tables.contains_key(*new_name)
                && !claimed.contains(*new_name)
                && new_table.columns == old_table.columns
        });
        if let Some((new_name, _)) = found {
            claimed.insert(new_name.clone());
            renames.push((old_name.clone(), new_name.clone()));
        }
    }
    renames
}

/// The primary-key columns, in key order.
fn pk_columns(table: &Table) -> Vec<String> {
    let mut columns: Vec<(&String, &Column)> = table
        .columns
        .iter()
        .filter(|(_, column)| column.pk > 0)
        .collect();
    columns.sort_by_key(|(_, column)| column.pk);
    columns.into_iter().map(|(name, _)| name.clone()).collect()
}

/// Whether a table can be altered in place or must be rebuilt: a removed
/// column, a changed type or a changed primary key is a rebuild.
fn needs_rebuild(live: &Table, target: &Table) -> bool {
    live.columns.iter().any(|(name, column)| {
        target
            .columns
            .get(name)
            .is_none_or(|wanted| wanted.pg_type != column.pg_type)
    }) || pk_columns(live) != pk_columns(target)
}

/// Creates `table` (columns, primary key, `CHECK`s and unique constraints) in
/// the live schema; foreign keys and indexes are reconciled afterwards.
async fn create_table(conn: &mut PgConnection, name: &str, table: &Table) -> Result<()> {
    let schema = Schema {
        tables: BTreeMap::from([(name.to_owned(), table.clone())]),
        indexes: BTreeMap::new(),
    };
    for statement in translate_tables(&schema) {
        execute(conn, &statement).await?;
    }
    Ok(())
}

/// Alters a table whose live columns are a subset of the target's, with the
/// same types and primary key.
async fn alter_table(
    conn: &mut PgConnection,
    name: &str,
    live: &Table,
    target: &Table,
) -> Result<()> {
    let table = quote_ident(name);
    for (column_name, column) in &target.columns {
        let column_ref = format!("TABLE {table} ALTER COLUMN {}", quote_ident(column_name));
        match live.columns.get(column_name) {
            None => {
                execute(
                    conn,
                    &format!(
                        "ALTER TABLE {table} ADD COLUMN {}",
                        column_definition(column_name, column)
                    ),
                )
                .await?;
            }
            Some(current) => {
                if current.identity != column.identity {
                    if current.identity {
                        execute(conn, &format!("ALTER {column_ref} DROP IDENTITY IF EXISTS"))
                            .await?;
                    }
                    if column.identity {
                        if current.default.is_some() {
                            execute(conn, &format!("ALTER {column_ref} DROP DEFAULT")).await?;
                        }
                        execute(
                            conn,
                            &format!("ALTER {column_ref} ADD GENERATED BY DEFAULT AS IDENTITY"),
                        )
                        .await?;
                    }
                }
                if !column.identity && current.default != column.default {
                    let action = match &column.default {
                        Some(default) => format!("SET DEFAULT {default}"),
                        None => "DROP DEFAULT".to_owned(),
                    };
                    execute(conn, &format!("ALTER {column_ref} {action}")).await?;
                }
                if current.not_null != column.not_null {
                    let action = if column.not_null {
                        "SET NOT NULL"
                    } else {
                        "DROP NOT NULL"
                    };
                    execute(conn, &format!("ALTER {column_ref} {action}")).await?;
                }
            }
        }
    }
    reconcile_uniques(conn, name, target).await?;
    reconcile_checks(conn, name, target).await?;
    Ok(())
}

/// Rebuilds a table to the target shape, keeping the rows of the columns both
/// shapes share (SQLite's own table-rebuild pattern).
async fn rebuild_table(
    conn: &mut PgConnection,
    name: &str,
    live: &Table,
    target: &Table,
) -> Result<()> {
    let shadow = format!("{name}__ferrofin_upgrade");
    execute(
        conn,
        &format!("DROP TABLE IF EXISTS {} CASCADE", quote_ident(&shadow)),
    )
    .await?;
    create_table(conn, &shadow, target).await?;
    let common: Vec<String> = target
        .columns
        .keys()
        .filter(|column| live.columns.contains_key(*column))
        .cloned()
        .collect();
    if !common.is_empty() {
        let columns = common
            .iter()
            .map(|column| quote_ident(column))
            .collect::<Vec<_>>()
            .join(", ");
        execute(
            conn,
            &format!(
                "INSERT INTO {} ({columns}) SELECT {columns} FROM {}",
                quote_ident(&shadow),
                quote_ident(name)
            ),
        )
        .await?;
    }
    // `CASCADE` drops the foreign keys of other tables that reference this one;
    // the reconciliation below re-adds the ones the target still has.
    execute(conn, &format!("DROP TABLE {} CASCADE", quote_ident(name))).await?;
    execute(
        conn,
        &format!(
            "ALTER TABLE {} RENAME TO {}",
            quote_ident(&shadow),
            quote_ident(name)
        ),
    )
    .await?;
    Ok(())
}

/// Drops the live unique constraints the target does not have and adds the
/// missing ones, matched by their column list.
async fn reconcile_uniques(conn: &mut PgConnection, name: &str, target: &Table) -> Result<()> {
    let rows = sqlx::query(
        "SELECT c.conname, \
                (SELECT array_agg(a.attname ORDER BY k.ord) FROM unnest(c.conkey) \
                   WITH ORDINALITY AS k(attnum, ord) \
                   JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum) AS cols \
         FROM pg_constraint c \
         JOIN pg_class r ON r.oid = c.conrelid \
         JOIN pg_namespace n ON n.oid = r.relnamespace \
         WHERE c.contype = 'u' AND n.nspname = current_schema() AND r.relname = $1",
    )
    .bind(name)
    .fetch_all(&mut *conn)
    .await?;
    let mut desired = target.uniques.clone();
    for row in rows {
        let constraint: String = row.get("conname");
        let columns: Vec<String> = row.get("cols");
        if desired.remove(&columns) {
            continue;
        }
        drop_referencing_foreign_keys(conn, name, &columns).await?;
        execute(
            conn,
            &format!(
                "ALTER TABLE {} DROP CONSTRAINT {}",
                quote_ident(name),
                quote_ident(&constraint)
            ),
        )
        .await?;
    }
    for columns in desired {
        let columns = columns
            .iter()
            .map(|column| quote_ident(column))
            .collect::<Vec<_>>()
            .join(", ");
        execute(
            conn,
            &format!("ALTER TABLE {} ADD UNIQUE ({columns})", quote_ident(name)),
        )
        .await?;
    }
    Ok(())
}

/// Drops the foreign keys of other tables that reference `columns` of
/// `parent`, so a unique constraint on them can be dropped; the foreign-key
/// reconciliation re-adds the ones the target keeps.
async fn drop_referencing_foreign_keys(
    conn: &mut PgConnection,
    parent: &str,
    columns: &[String],
) -> Result<()> {
    let rows = sqlx::query(
        "SELECT c.conname, r.relname AS child, \
                (SELECT array_agg(a.attname ORDER BY k.ord) FROM unnest(c.confkey) \
                   WITH ORDINALITY AS k(attnum, ord) \
                   JOIN pg_attribute a ON a.attrelid = c.confrelid AND a.attnum = k.attnum) AS cols \
         FROM pg_constraint c \
         JOIN pg_class r ON r.oid = c.conrelid \
         JOIN pg_class p ON p.oid = c.confrelid \
         JOIN pg_namespace n ON n.oid = p.relnamespace \
         WHERE c.contype = 'f' AND n.nspname = current_schema() AND p.relname = $1",
    )
    .bind(parent)
    .fetch_all(&mut *conn)
    .await?;
    for row in rows {
        let mut referenced: Vec<String> = row.get("cols");
        referenced.sort();
        let mut wanted = columns.to_vec();
        wanted.sort();
        if referenced != wanted {
            continue;
        }
        let child: String = row.get("child");
        let constraint: String = row.get("conname");
        execute(
            conn,
            &format!(
                "ALTER TABLE {} DROP CONSTRAINT {}",
                quote_ident(&child),
                quote_ident(&constraint)
            ),
        )
        .await?;
    }
    Ok(())
}

/// Drops every `CHECK` of the table and re-adds the target's when the two
/// sets differ. PostgreSQL deparses a `CHECK` (`x IN (a, b)` becomes
/// `x = ANY (ARRAY[a, b])`), so both sides are compared through
/// [`normalize_definition`].
async fn reconcile_checks(conn: &mut PgConnection, name: &str, target: &Table) -> Result<()> {
    let rows = sqlx::query(
        "SELECT c.conname, pg_get_constraintdef(c.oid) AS definition \
         FROM pg_constraint c \
         JOIN pg_class r ON r.oid = c.conrelid \
         JOIN pg_namespace n ON n.oid = r.relnamespace \
         WHERE c.contype = 'c' AND n.nspname = current_schema() AND r.relname = $1",
    )
    .bind(name)
    .fetch_all(&mut *conn)
    .await?;
    let live: BTreeSet<String> = rows
        .iter()
        .map(|row| normalized_check(row.get::<String, _>("definition").as_str()))
        .collect();
    let desired: BTreeSet<String> = target
        .checks
        .iter()
        .map(|check| normalize_definition(check))
        .collect();
    if live == desired {
        return Ok(());
    }
    for row in &rows {
        let constraint: String = row.get("conname");
        execute(
            conn,
            &format!(
                "ALTER TABLE {} DROP CONSTRAINT {}",
                quote_ident(name),
                quote_ident(&constraint)
            ),
        )
        .await?;
    }
    for check in &target.checks {
        execute(
            conn,
            &format!("ALTER TABLE {} ADD CHECK ({check})", quote_ident(name)),
        )
        .await?;
    }
    Ok(())
}

/// A `CHECK` definition without PostgreSQL's `CHECK` keyword, normalised for
/// comparison with SQLite's expression.
fn normalized_check(definition: &str) -> String {
    let trimmed = definition.trim();
    // `get(..5)` rather than `&trimmed[..5]`: the slice panics when a
    // multibyte character straddles byte 5. Strip the matched prefix itself
    // (in whatever case it was written) rather than a fixed byte offset.
    let without_keyword = trimmed
        .get(..5)
        .filter(|prefix| prefix.eq_ignore_ascii_case("CHECK"))
        .and_then(|prefix| trimmed.strip_prefix(prefix))
        .unwrap_or(trimmed);
    normalize_definition(without_keyword)
}

/// Drops the live indexes the target does not have (or has with another
/// definition) and creates the missing ones.
async fn reconcile_indexes(conn: &mut PgConnection, live: &Schema, target: &Schema) -> Result<()> {
    let same = |name: &str, live: &Schema| -> bool {
        match (live.indexes.get(name), target.indexes.get(name)) {
            (Some(found), Some(wanted)) => {
                found.table == wanted.table
                    && found.unique == wanted.unique
                    && normalize_definition(&found.definition)
                        == normalize_definition(&wanted.definition)
            }
            _ => false,
        }
    };
    let dropped: Vec<String> = live
        .indexes
        .keys()
        .filter(|name| !same(name, live))
        .cloned()
        .collect();
    for name in dropped {
        execute(
            conn,
            &format!("DROP INDEX IF EXISTS {}", quote_ident(&name)),
        )
        .await?;
    }
    for (name, index) in &target.indexes {
        if same(name, live) {
            continue;
        }
        let unique = if index.unique { "UNIQUE " } else { "" };
        execute(
            conn,
            &format!(
                "CREATE {unique}INDEX {} ON {} {}",
                quote_ident(name),
                quote_ident(&index.table),
                index.definition
            ),
        )
        .await?;
    }
    Ok(())
}

/// One foreign key the target wants.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DesiredForeignKey {
    /// The constraint name the translation gives it.
    name: String,
    /// The referencing table.
    child: String,
    /// The referencing columns.
    columns: Vec<String>,
    /// The referenced table.
    parent: String,
    /// The referenced columns, paired with [`Self::columns`].
    referenced: Vec<String>,
    /// The `ON DELETE` action, in SQLite's spelling.
    on_delete: String,
}

impl DesiredForeignKey {
    /// The constraint without its name: what identifies it across a rename.
    fn shape(&self) -> (&str, &[String], &str, &[String], &str) {
        (
            &self.child,
            &self.columns,
            &self.parent,
            &self.referenced,
            &self.on_delete,
        )
    }
}

/// Every foreign key the target wants, one constraint per translated column
/// pair (the same shape [`crate::pg_schema::translate_foreign_keys`] creates).
fn desired_foreign_keys(target: &Schema) -> Vec<DesiredForeignKey> {
    let mut out = Vec::new();
    for (table, shape) in &target.tables {
        for key in &shape.foreign_keys {
            out.push(DesiredForeignKey {
                name: shorten(&format!("{table}_{}_fkey", key.from)),
                child: table.clone(),
                columns: vec![key.from.clone()],
                parent: key.target.clone(),
                referenced: vec![key.to.clone()],
                on_delete: key.on_delete.clone(),
            });
        }
    }
    out
}

/// Drops the live foreign keys the target does not want and adds the missing
/// ones (`NOT VALID`, then validated, so the add does not hold the long lock).
async fn reconcile_foreign_keys(conn: &mut PgConnection, target: &Schema) -> Result<()> {
    let rows = sqlx::query(
        "SELECT c.conname, tc.relname AS child, \
                (SELECT array_agg(a.attname ORDER BY k.ord) FROM unnest(c.conkey) \
                   WITH ORDINALITY AS k(attnum, ord) \
                   JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum) AS cols, \
                rt.relname AS parent, \
                (SELECT array_agg(a.attname ORDER BY k.ord) FROM unnest(c.confkey) \
                   WITH ORDINALITY AS k(attnum, ord) \
                   JOIN pg_attribute a ON a.attrelid = c.confrelid AND a.attnum = k.attnum) AS refs, \
                c.confdeltype::text AS on_delete \
         FROM pg_constraint c \
         JOIN pg_class tc ON tc.oid = c.conrelid \
         JOIN pg_class rt ON rt.oid = c.confrelid \
         JOIN pg_namespace n ON n.oid = tc.relnamespace \
         WHERE c.contype = 'f' AND n.nspname = current_schema()",
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut desired = desired_foreign_keys(target);
    for row in rows {
        let name: String = row.get("conname");
        let child: String = row.get("child");
        let columns: Vec<String> = row.get("cols");
        let parent: String = row.get("parent");
        let referenced: Vec<String> = row.get("refs");
        let action: String = row.get("on_delete");
        let on_delete = crate::pg_schema::on_delete_name(&action).to_owned();
        let shape = (
            child.as_str(),
            columns.as_slice(),
            parent.as_str(),
            referenced.as_slice(),
            on_delete.as_str(),
        );
        if let Some(at) = desired.iter().position(|wanted| wanted.shape() == shape) {
            desired.swap_remove(at);
            continue;
        }
        execute(
            conn,
            &format!(
                "ALTER TABLE {} DROP CONSTRAINT {}",
                quote_ident(&child),
                quote_ident(&name)
            ),
        )
        .await?;
    }
    for wanted in desired {
        let columns = wanted
            .columns
            .iter()
            .map(|column| quote_ident(column))
            .collect::<Vec<_>>()
            .join(", ");
        let referenced = wanted
            .referenced
            .iter()
            .map(|column| quote_ident(column))
            .collect::<Vec<_>>()
            .join(", ");
        let mut statement = format!(
            "ALTER TABLE {} ADD CONSTRAINT {} FOREIGN KEY ({columns}) REFERENCES {} ({referenced})",
            quote_ident(&wanted.child),
            quote_ident(&wanted.name),
            quote_ident(&wanted.parent)
        );
        if !wanted.on_delete.eq_ignore_ascii_case("NO ACTION") {
            use std::fmt::Write as _;
            let _ = write!(statement, " ON DELETE {}", wanted.on_delete);
        }
        statement.push_str(" DEFERRABLE INITIALLY IMMEDIATE NOT VALID");
        execute(conn, &statement).await?;
        execute(
            conn,
            &format!(
                "ALTER TABLE {} VALIDATE CONSTRAINT {}",
                quote_ident(&wanted.child),
                quote_ident(&wanted.name)
            ),
        )
        .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A column of `table`'s shape, for building models by hand.
    fn column(pg_type: &str, pk: i64) -> Column {
        Column {
            pg_type: pg_type.to_owned(),
            not_null: pk > 0,
            default: None,
            pk,
            identity: pk > 0 && pg_type == "bigint",
        }
    }

    /// A schema with one table per (name, columns) pair.
    fn schema(tables: &[(&str, &[(&str, Column)])]) -> Schema {
        Schema {
            tables: tables
                .iter()
                .map(|(name, columns)| {
                    (
                        (*name).to_owned(),
                        Table {
                            columns: columns
                                .iter()
                                .map(|(column_name, shape)| {
                                    ((*column_name).to_owned(), shape.clone())
                                })
                                .collect(),
                            ..Table::default()
                        },
                    )
                })
                .collect(),
            indexes: BTreeMap::new(),
        }
    }

    #[test]
    fn a_table_with_identical_columns_under_a_new_name_is_a_rename() {
        let live = schema(&[("HermitMeta", &[("Key", column("text", 1))])]);
        let target = schema(&[("FerrofinMeta", &[("Key", column("text", 1))])]);
        assert_eq!(
            detect_renames(&live, &target),
            [("HermitMeta".to_owned(), "FerrofinMeta".to_owned())]
        );
    }

    #[test]
    fn a_table_that_kept_its_name_is_not_a_rename() {
        let live = schema(&[("FerrofinMeta", &[("Key", column("text", 1))])]);
        let target = schema(&[
            ("FerrofinMeta", &[("Key", column("text", 1))]),
            ("FerrofinNew", &[("Key", column("text", 1))]),
        ]);
        assert_eq!(detect_renames(&live, &target), []);
    }

    #[test]
    fn a_different_column_map_is_not_a_rename() {
        let live = schema(&[("Old", &[("Key", column("text", 1))])]);
        let target = schema(&[(
            "New",
            &[("Key", column("text", 1)), ("Value", column("text", 0))],
        )]);
        assert_eq!(detect_renames(&live, &target), []);
    }

    #[test]
    fn added_columns_are_altered_in_place() {
        let live = schema(&[("t", &[("Id", column("bigint", 1))])]);
        let target = schema(&[(
            "t",
            &[("Id", column("bigint", 1)), ("Extra", column("text", 0))],
        )]);
        assert!(!needs_rebuild(&live.tables["t"], &target.tables["t"]));
    }

    #[test]
    fn a_dropped_column_or_changed_type_or_key_is_rebuilt() {
        let live = schema(&[(
            "t",
            &[("Id", column("bigint", 1)), ("Gone", column("text", 0))],
        )]);
        let dropped = schema(&[("t", &[("Id", column("bigint", 1))])]);
        assert!(needs_rebuild(&live.tables["t"], &dropped.tables["t"]));

        let retyped = schema(&[(
            "t",
            &[("Id", column("bigint", 1)), ("Gone", column("bigint", 0))],
        )]);
        assert!(needs_rebuild(&live.tables["t"], &retyped.tables["t"]));

        let rekeyed = schema(&[(
            "t",
            &[("Id", column("bigint", 0)), ("Gone", column("text", 1))],
        )]);
        assert!(needs_rebuild(&live.tables["t"], &rekeyed.tables["t"]));
    }

    #[test]
    fn a_check_is_compared_without_postgresql_wrapping() {
        assert_eq!(
            normalized_check("CHECK ((x > 0))"),
            normalize_definition("x > 0")
        );
        assert_eq!(
            normalized_check("CHECK ((kind = ANY (ARRAY['a'::text, 'b'::text])))"),
            normalize_definition("kind IN ('a', 'b')")
        );
    }

    #[test]
    fn a_check_keyword_is_stripped_case_insensitively() {
        assert_eq!(
            normalized_check("check ((x > 0))"),
            normalize_definition("x > 0")
        );
        assert_eq!(normalized_check("CHECK"), normalize_definition(""));
    }

    #[test]
    fn a_multibyte_prefix_straddling_byte_five_does_not_panic() {
        // Three `é`s are six bytes: byte 5 falls inside the third one, where
        // the old `&trimmed[..5]` panicked.
        let definition = "ééé ((x > 0))";
        assert_eq!(
            normalized_check(definition),
            normalize_definition(definition)
        );
        // Shorter than five bytes, and a multibyte start alike, are left whole.
        assert_eq!(normalized_check("éé"), normalize_definition("éé"));
        assert_eq!(normalized_check(""), normalize_definition(""));
    }
}
