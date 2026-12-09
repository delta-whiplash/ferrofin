//! `ferrofin-server db-migrate`: copies a whole database between SQLite and
//! PostgreSQL, in either direction, translating the schema and carrying the
//! data losslessly (`ferrofin-db::pg_schema`, `ferrofin-db::transfer`).
//!
//! The source is never written. `sqlite -> postgres` needs an empty PostgreSQL
//! database; `postgres -> sqlite` needs a SQLite file that is new or empty (the
//! tool migrates it and empties it first).
//!
//! The PostgreSQL database this writes holds the data and the translated
//! schema. The PostgreSQL backend's own migration baseline (`PG-05`) is still to
//! come, so a Ferrofin server does not boot on it yet: today this is the data
//! half of the round trip.

use anyhow::Context as _;
use ferrofin_db::Database;
use ferrofin_db::pg_schema::{read_postgres, read_sqlite};
use ferrofin_db::transfer::{copy_all_to_postgres, copy_all_to_sqlite};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{AssertSqlSafe, Connection, PgConnection};

/// The `db-migrate` subcommand's arguments.
#[derive(Debug, Clone, clap::Args)]
pub struct DbMigrateArgs {
    /// The database to read: `sqlite:///path/to.db` or `postgres://…`.
    #[arg(long)]
    pub from: String,
    /// The database to write, of the other kind.
    #[arg(long)]
    pub to: String,
}

/// Which database a URL names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// SQLite, by file.
    Sqlite,
    /// PostgreSQL, by server.
    Postgres,
}

/// The kind of database `url` names.
fn kind(url: &str) -> anyhow::Result<Kind> {
    if url.starts_with("sqlite:") {
        Ok(Kind::Sqlite)
    } else if url.starts_with("postgres://") || url.starts_with("postgresql://") {
        Ok(Kind::Postgres)
    } else {
        anyhow::bail!("`{url}` is not a sqlite:// or postgres:// URL")
    }
}

/// The file path of a `sqlite://` URL (`sqlite:///a/b.db` is `/a/b.db`).
fn sqlite_path(url: &str) -> anyhow::Result<std::path::PathBuf> {
    let path = url
        .strip_prefix("sqlite://")
        .or_else(|| url.strip_prefix("sqlite:"))
        .unwrap_or(url);
    anyhow::ensure!(
        !path.is_empty() && path != ":memory:",
        "`{url}` names no file"
    );
    Ok(std::path::PathBuf::from(path))
}

/// Runs the copy.
///
/// # Errors
/// A URL of the wrong kind, a target that is not empty, or a copy failure
/// (a value the target cannot hold, a database error).
pub async fn run(args: &DbMigrateArgs) -> anyhow::Result<()> {
    match (kind(&args.from)?, kind(&args.to)?) {
        (Kind::Sqlite, Kind::Postgres) => sqlite_to_postgres(args).await,
        (Kind::Postgres, Kind::Sqlite) => postgres_to_sqlite(args).await,
        _ => anyhow::bail!("--from and --to must be one SQLite and one PostgreSQL URL"),
    }
}

/// Copies SQLite into an empty PostgreSQL database, in one transaction.
async fn sqlite_to_postgres(args: &DbMigrateArgs) -> anyhow::Result<()> {
    let source = Database::connect(&args.from)
        .await
        .context("open the SQLite source")?;
    let mut target = PgConnection::connect(&args.to)
        .await
        .context("open the PostgreSQL target")?;
    let existing: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM information_schema.tables \
         WHERE table_schema = 'public' AND table_type = 'BASE TABLE'",
    )
    .fetch_one(&mut target)
    .await
    .context("inspect the PostgreSQL target")?;
    anyhow::ensure!(
        existing == 0,
        "the PostgreSQL `public` schema is not empty ({existing} tables); point --to at an empty database"
    );
    sqlx::query("BEGIN")
        .execute(&mut target)
        .await
        .context("begin")?;
    let report = copy_all_to_postgres(source.pool(), &mut target).await?;
    sqlx::query("COMMIT")
        .execute(&mut target)
        .await
        .context("commit")?;
    println!(
        "Copied {} tables, {} rows from {} to {}.",
        report.tables, report.rows, args.from, args.to
    );
    Ok(())
}

/// Copies PostgreSQL into a newly migrated, emptied SQLite file.
async fn postgres_to_sqlite(args: &DbMigrateArgs) -> anyhow::Result<()> {
    let mut source = PgConnection::connect(&args.from)
        .await
        .context("open the PostgreSQL source")?;
    let path = sqlite_path(&args.to)?;
    if let Ok(metadata) = std::fs::metadata(&path) {
        anyhow::ensure!(
            metadata.len() == 0,
            "{} already exists and is not empty; point --to at a new file",
            path.display()
        );
    }
    let target = Database::connect(&args.to)
        .await
        .context("open the SQLite target")?;
    target
        .run_migrations()
        .await
        .context("migrate the SQLite target")?;
    // One connection with foreign keys off: rows copy in any order, and the
    // checks at the end are the arbiter.
    let writer = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(&path)
                .foreign_keys(false),
        )
        .await
        .context("open the SQLite target for writing")?;

    let source_model = read_postgres(&mut source, "public")
        .await
        .context("read the PostgreSQL schema")?;
    let target_model = read_sqlite(&writer)
        .await
        .context("read the SQLite schema")?;
    anyhow::ensure!(
        source_model.tables.keys().eq(target_model.tables.keys()),
        "the PostgreSQL and SQLite table sets differ (is the target a Ferrofin database of the same version?)"
    );
    for table in target_model.tables.keys() {
        sqlx::query(AssertSqlSafe(format!("DELETE FROM \"{table}\"")))
            .execute(&writer)
            .await
            .with_context(|| format!("empty {table}"))?;
    }
    sqlx::query("DELETE FROM sqlite_sequence")
        .execute(&writer)
        .await
        .ok();

    let report = copy_all_to_sqlite(&mut source, &writer).await?;

    let integrity: String = sqlx::query_scalar("PRAGMA integrity_check")
        .fetch_one(&writer)
        .await
        .context("integrity_check")?;
    anyhow::ensure!(
        integrity == "ok",
        "the copied database fails integrity_check: {integrity}"
    );
    let dangling = sqlx::query("PRAGMA foreign_key_check")
        .fetch_all(&writer)
        .await
        .context("foreign_key_check")?;
    anyhow::ensure!(
        dangling.is_empty(),
        "the copied database has {} dangling foreign keys",
        dangling.len()
    );
    println!(
        "Copied {} tables, {} rows from {} to {}.",
        report.tables, report.rows, args.from, args.to
    );
    Ok(())
}
