//! The PostgreSQL migration baseline (`PG-05`).
//!
//! The SQLite chain stays the one source of truth. A PostgreSQL database
//! starts from its translation at the chain's head: the schema, the SQL
//! functions it defines, and the rows the chain seeds (the placeholder item,
//! `FerrofinMeta`'s values, ...). Exactly one baseline version is recorded in
//! `_sqlx_migrations`, so a restart is a no-op:
//!
//! - no `_sqlx_migrations` row and an empty schema: translate the head
//!   SQLite database (schema + seed rows + sequence high-water marks) into
//!   PostgreSQL and record the baseline, in one transaction;
//! - one row at this build's head: nothing to do;
//! - anything else: refused. A row older than this build's head would need
//!   the translated delta between the two versions, which does not exist yet
//!   (`docs/investigations/postgres-ha-distributed.md`, `PG-05`); a row newer
//!   than it was written by a newer build, whose schema this one cannot know.

use sha2::{Digest, Sha384};
use sqlx::Connection as _;

use crate::database::schema_head;
use crate::{Database, DbError, Result};

/// The `_sqlx_migrations` table, in the shape sqlx creates on PostgreSQL.
const CREATE_MIGRATIONS: &str = "\
CREATE TABLE IF NOT EXISTS _sqlx_migrations (
    version BIGINT PRIMARY KEY,
    description TEXT NOT NULL,
    installed_on TIMESTAMPTZ NOT NULL DEFAULT now(),
    success BOOLEAN NOT NULL,
    checksum BYTEA NOT NULL,
    execution_time BIGINT NOT NULL
)";

/// The description of the one baseline row.
const BASELINE_DESCRIPTION: &str = "ferrofin postgres baseline";

/// Runs the PostgreSQL migration step of [`Database::run_migrations`].
pub(crate) async fn run(db: &Database) -> Result<()> {
    let pool = db
        .postgres_pool()
        .ok_or_else(|| DbError::PostgresMigration {
            reason: "the handle is not a PostgreSQL database".to_owned(),
        })?;
    let mut conn = pool.acquire().await?;
    sqlx::query(CREATE_MIGRATIONS).execute(&mut *conn).await?;
    let versions: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
            .fetch_all(&mut *conn)
            .await?;
    let head = schema_head();
    match versions.as_slice() {
        [] => baseline(&mut conn, head).await?,
        [version] if *version == head => {
            tracing::debug!(version, "PostgreSQL schema is at the baseline");
        }
        [version] if *version > head => {
            return Err(DbError::PostgresMigration {
                reason: format!(
                    "the database records baseline {version}, written by a newer build than \
                     this one (head {head}); upgrade the server"
                ),
            });
        }
        [version] => {
            return Err(DbError::PostgresMigration {
                reason: format!(
                    "the database records baseline {version}, older than this build's head \
                     {head}; there is no translated delta migration yet \
                     (docs/investigations/postgres-ha-distributed.md, PG-05)"
                ),
            });
        }
        recorded => {
            return Err(DbError::PostgresMigration {
                reason: format!(
                    "the database records {} migrations {recorded:?}, not one baseline",
                    recorded.len()
                ),
            });
        }
    }
    // The SQLite path's post-migration `foreign_key_check` seatbelt, plus the
    // structural checks PostgreSQL can answer: every boot, after the
    // migrations, before anything is served (`PG-06`).
    crate::postgres_integrity::check(&mut conn).await?;
    Ok(())
}

/// Translates the head SQLite database into an empty PostgreSQL schema and
/// records the baseline row, in one transaction.
async fn baseline(conn: &mut sqlx::PgConnection, head: i64) -> Result<()> {
    let occupied: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM information_schema.tables \
         WHERE table_schema = current_schema() AND table_type = 'BASE TABLE' \
           AND table_name <> '_sqlx_migrations'",
    )
    .fetch_one(&mut *conn)
    .await?;
    if occupied > 0 {
        return Err(DbError::PostgresMigration {
            reason: format!(
                "the schema holds {occupied} tables but no baseline in _sqlx_migrations; \
                 point the server at an empty PostgreSQL database, or restore a Ferrofin one"
            ),
        });
    }

    // The SQLite chain at head: the schema's source and the rows it seeds.
    let sqlite = Database::connect_in_memory().await?;
    // Boxed: `run_migrations` dispatches back here on a PostgreSQL handle,
    // which this in-memory SQLite one is not, and the compiler cannot know.
    Box::pin(sqlite.run_migrations()).await?;
    let model = crate::pg_schema::read_sqlite(sqlite.pool()).await?;
    let translated = crate::pg_schema::translate(&model).join(";\n");
    let checksum = Sha384::digest(translated.as_bytes()).to_vec();

    let mut tx = conn.begin().await?;
    let report = crate::transfer::copy_all_to_postgres(sqlite.pool(), &mut tx)
        .await
        .map_err(|error| match error {
            crate::transfer::TransferError::Sqlx(error) => DbError::Sqlx(error),
            other => DbError::PostgresMigration {
                reason: format!("the baseline copy failed: {other}"),
            },
        })?;
    sqlx::query(
        "INSERT INTO _sqlx_migrations \
         (version, description, success, checksum, execution_time) \
         VALUES ($1, $2, TRUE, $3, 0)",
    )
    .bind(head)
    .bind(BASELINE_DESCRIPTION)
    .bind(checksum)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    tracing::info!(
        version = head,
        tables = report.tables,
        rows = report.rows,
        "PostgreSQL schema created from the translated SQLite baseline"
    );
    Ok(())
}
