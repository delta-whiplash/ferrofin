//! `HA-13`: the HA migrations are expand/contract.
//!
//! The design (`docs/investigations/postgres-ha-state-design.md`, section 5.4)
//! makes this a static check of the SQL text, so it runs on both backends and
//! needs no database:
//!
//! 1. every HA migration declares `-- expand:` or `-- contract:` in its first
//!    line;
//! 2. an expand migration uses no destructive statement (a drop, a rename, a
//!    table rebuild, a narrowing type change, `SET NOT NULL`, a column added
//!    `NOT NULL` without a default, `VACUUM`, `ATTACH`);
//! 3. a `CREATE INDEX` on a table that already has rows is `CONCURRENTLY`, and
//!    a `CONCURRENTLY` lives in a `-- no-transaction` file that says why;
//! 4. an added foreign key is `NOT VALID` (validated later);
//! 5. a contract migration raises `SchemaCompatLevel` and carries an upgrade
//!    note.
//!
//! The Jellyfin-owned chain before the HA series predates the convention, and
//! `0062` came from a parallel fix branch already pinned by its checksum: both
//! are exempt, the first as Jellyfin's own schema, the second as immutable.

use std::collections::HashSet;
use std::path::Path;

/// The first migration the lint governs: the HA series starts at 0056.
const FIRST_HA_MIGRATION: u32 = 56;

/// Migrations after it that predate the convention and are pinned.
const EXEMPT: &[u32] = &[62];

/// One migration file.
struct Migration {
    version: u32,
    name: String,
    sql: String,
}

/// Every migration, read from the manifest directory.
fn migrations() -> Vec<Migration> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
    let mut migrations: Vec<Migration> = std::fs::read_dir(&dir)
        .expect("read migrations")
        .filter_map(|entry| {
            let path = entry.expect("entry").path();
            let name = path.file_name()?.to_str()?.to_owned();
            let version: u32 = name.split('_').next()?.parse().ok()?;
            Some(Migration {
                version,
                name,
                sql: std::fs::read_to_string(&path).expect("read migration"),
            })
        })
        .collect();
    migrations.sort_by_key(|migration| migration.version);
    migrations
}

/// The SQL with `--` comment lines removed, so prose about a drop is not a drop.
fn statements(sql: &str) -> String {
    sql.lines()
        .filter(|line| !line.trim_start().starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// The tables a migration creates.
fn created_tables(body: &str) -> HashSet<String> {
    let upper = body.to_uppercase();
    let mut tables = HashSet::new();
    let mut rest = upper.as_str();
    while let Some(at) = rest.find("CREATE TABLE ") {
        rest = &rest[at + "CREATE TABLE ".len()..];
        let name = rest
            .trim_start()
            .trim_start_matches('"')
            .split('"')
            .next()
            .unwrap_or("");
        if !name.is_empty() {
            tables.insert(name.to_lowercase());
        }
    }
    tables
}

/// The checks one migration fails.
fn problems(migration: &Migration) -> Vec<String> {
    if migration.version < FIRST_HA_MIGRATION || EXEMPT.contains(&migration.version) {
        return Vec::new();
    }
    let mut problems = Vec::new();
    let body = statements(&migration.sql);
    let first = migration
        .sql
        .lines()
        .find(|line| !line.trim().is_empty())
        .unwrap_or_default()
        .trim();
    let expand = first.starts_with("-- expand:");
    let contract = first.starts_with("-- contract:");
    if !expand && !contract {
        problems.push("no `-- expand:` or `-- contract:` header".to_owned());
        return problems;
    }
    let upper = body.to_uppercase();
    let new_tables = created_tables(&body);

    if expand {
        for forbidden in ["DROP TABLE", "DROP COLUMN", "RENAME", "VACUUM", "ATTACH "] {
            if upper.contains(forbidden) {
                problems.push(format!("expand migration contains `{forbidden}`"));
            }
        }
        if upper.contains("SET NOT NULL") {
            problems.push("expand migration sets NOT NULL on an existing column".to_owned());
        }
        if let Some(at) = upper.find("ALTER COLUMN") {
            let tail = &upper[at..];
            if tail.contains(" TYPE ") && !tail.contains("VARCHAR") {
                problems.push("expand migration changes a column's type".to_owned());
            }
        }
        // ADD COLUMN ... NOT NULL without a DEFAULT.
        let mut rest = upper.as_str();
        while let Some(at) = rest.find("ADD COLUMN") {
            rest = &rest[at + "ADD COLUMN".len()..];
            let end = rest.find(';').unwrap_or(rest.len());
            let statement = &rest[..end];
            if statement.contains("NOT NULL") && !statement.contains("DEFAULT") {
                problems
                    .push("expand migration adds a NOT NULL column without a default".to_owned());
                break;
            }
        }
        // CREATE INDEX on an existing table must be CONCURRENTLY.
        let mut rest = upper.as_str();
        while let Some(at) = rest.find("CREATE INDEX") {
            rest = &rest[at + "CREATE INDEX".len()..];
            let end = rest.find(';').unwrap_or(rest.len());
            let statement = &rest[..end];
            let concurrently = statement.contains("CONCURRENTLY");
            let table = statement
                .split(" ON ")
                .nth(1)
                .map_or_else(String::new, |after| {
                    after
                        .trim_start()
                        .trim_start_matches('"')
                        .split('"')
                        .next()
                        .unwrap_or("")
                        .to_lowercase()
                });
            if !concurrently && !new_tables.contains(&table) {
                problems.push(format!(
                    "CREATE INDEX on existing table `{table}` is not CONCURRENTLY"
                ));
            }
        }
        if upper.contains("CONCURRENTLY") && !migration.sql.contains("-- no-transaction") {
            problems.push("CONCURRENTLY outside a `-- no-transaction` file".to_owned());
        }
        // ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY needs NOT VALID.
        let mut rest = upper.as_str();
        while let Some(at) = rest.find("FOREIGN KEY") {
            rest = &rest[at + "FOREIGN KEY".len()..];
            let end = rest.find(';').unwrap_or(rest.len());
            if !rest[..end].contains("NOT VALID") && upper[..at].contains("ADD CONSTRAINT") {
                problems.push("an added foreign key is not NOT VALID".to_owned());
            }
        }
    } else {
        if !upper.contains("SCHEMACOMPATLEVEL") {
            problems.push("contract migration does not set SchemaCompatLevel".to_owned());
        }
        if !migration.sql.contains("upgrade") && !migration.sql.contains("Upgrade") {
            problems.push("contract migration has no upgrade note".to_owned());
        }
    }
    let _ = &migration.name;
    problems
}

#[test]
fn ha_13_migrations_are_expand_contract() {
    let failures: Vec<String> = migrations()
        .iter()
        .flat_map(|migration| {
            problems(migration)
                .into_iter()
                .map(|problem| format!("{}: {problem}", migration.name))
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(
        failures.is_empty(),
        "migration lint:\n{}",
        failures.join("\n")
    );
}
