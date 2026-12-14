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
//! - one row at this build's head: converge the helper functions (and the
//!   recorded baseline checksum) onto this build's translation, so a
//!   translator-only change at the same head reaches databases an older
//!   build already baselined;
//! - one row older than this build's head: upgrade. Each missing migration is
//!   applied in order as the structural delta between the translation of the
//!   chain before it and after it ([`crate::pg_upgrade`]), in one transaction
//!   that also moves the recorded version, so a failure leaves the database at
//!   the version it started from. Rows are preserved;
//! - one row newer than it: refused. It was written by a newer build, whose
//!   schema this one cannot know;
//! - more than one row: refused.
//!
//! The upgrade is expand/contract because the chain it replays is: an expand
//! migration only adds (columns, tables, constraints), so a previous binary
//! running beside it keeps working; a contract migration is the one that
//! raises `SchemaCompatLevel`, which makes the previous binary unready by
//! design (`HA-10`, `HA-13`).

use sha2::{Digest, Sha384};
use sqlx::{AssertSqlSafe, Connection as _};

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
    // `CREATE TABLE IF NOT EXISTS` is not race-proof on PostgreSQL: two pods
    // cold-booting one empty schema can both pass its catalog check and the
    // loser dies on `pg_type_typname_nsp_index`. Creating the history table
    // under the writer lock, in its own short transaction, serializes that;
    // the baseline (and upgrade) transactions re-read behind the same lock.
    let mut tx = conn.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(crate::executor::WRITER_LOCK_KEY)
        .execute(&mut *tx)
        .await?;
    sqlx::query(CREATE_MIGRATIONS).execute(&mut *tx).await?;
    tx.commit().await?;
    let versions: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
            .fetch_all(&mut *conn)
            .await?;
    let head = schema_head();
    match versions.as_slice() {
        [] => baseline(&mut conn, head).await?,
        [version] if *version == head => {
            converge_functions(&mut conn, head).await?;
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
            upgrade(&mut conn, *version, head).await?;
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

/// The recorded baseline checksum for `model`: SHA-384 of this build's
/// translation of it, joined the way the baseline and the upgrade write it.
fn baseline_checksum(model: &crate::pg_schema::Schema) -> Vec<u8> {
    Sha384::digest(crate::pg_schema::translate(model).join(";\n").as_bytes()).to_vec()
}

/// Converges the helper functions of a database already at `head` onto this
/// build's translation, and refreshes the recorded baseline checksum to
/// match, in one writer-locked transaction.
///
/// The head match used to be a no-op, so a translator-only change at the
/// same head (a new or corrected helper function, with no SQLite migration
/// to bump the recorded version) never reached a database an older build
/// had baselined, and its stale checksum described a translation the
/// database no longer had once the functions were replaced. A checksum
/// mismatch here is therefore refreshed, not refused: refusing it would
/// brick exactly the databases this convergence exists to heal (the
/// `PG-06` check after the migrations still refuses a live schema whose
/// tables or indexes differ from this build's). Building the head model
/// happens before the transaction, so the writer lock is not held across
/// it, as in [`baseline`].
async fn converge_functions(conn: &mut sqlx::PgConnection, head: i64) -> Result<()> {
    let sqlite = Database::connect_in_memory().await?;
    Box::pin(sqlite.run_migrations()).await?;
    let model = crate::pg_schema::read_sqlite(sqlite.pool()).await?;
    let checksum = baseline_checksum(&model);

    let mut tx = conn.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(crate::executor::WRITER_LOCK_KEY)
        .execute(&mut *tx)
        .await?;
    let recorded: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
            .fetch_all(&mut *tx)
            .await?;
    if recorded.as_slice() != [head] {
        return Err(DbError::PostgresMigration {
            reason: format!(
                "the recorded baseline changed while the helper functions were being \
                 converged ({recorded:?}, expected [{head}]); restart the server"
            ),
        });
    }
    for statement in crate::pg_schema::translate_functions() {
        sqlx::query(AssertSqlSafe(statement))
            .execute(&mut *tx)
            .await?;
    }
    let stored: Vec<u8> =
        sqlx::query_scalar("SELECT checksum FROM _sqlx_migrations WHERE version = $1")
            .bind(head)
            .fetch_one(&mut *tx)
            .await?;
    if stored != checksum {
        sqlx::query("UPDATE _sqlx_migrations SET checksum = $1 WHERE version = $2")
            .bind(&checksum)
            .bind(head)
            .execute(&mut *tx)
            .await?;
        tracing::info!(
            version = head,
            "PostgreSQL baseline checksum refreshed for the current translation"
        );
    }
    tx.commit().await?;
    tracing::debug!(
        version = head,
        "PostgreSQL helper functions converged at the baseline"
    );
    Ok(())
}

/// Translates the head SQLite database into an empty PostgreSQL schema and
/// records the baseline row, in one transaction.
///
/// Two pods cold-booting an empty schema at once both read no recorded
/// version before either commits, so the transaction serializes on the
/// writer advisory lock (the first statement, as `begin_write` takes it) and
/// re-reads the recorded versions behind it — the upgrade path's treatment.
/// The loser of that race sees the winner's `[head]` and is a no-op instead
/// of dying on the duplicate tables the winner created.
async fn baseline(conn: &mut sqlx::PgConnection, head: i64) -> Result<()> {
    // The SQLite chain at head: the schema's source and the rows it seeds.
    // Built before the transaction, so the writer lock is not held across it.
    let sqlite = Database::connect_in_memory().await?;
    // Boxed: `run_migrations` dispatches back here on a PostgreSQL handle,
    // which this in-memory SQLite one is not, and the compiler cannot know.
    Box::pin(sqlite.run_migrations()).await?;
    let model = crate::pg_schema::read_sqlite(sqlite.pool()).await?;
    let checksum = baseline_checksum(&model);

    let mut tx = conn.begin().await?;
    // The writer lock first, before any read: a concurrent cold boot queues
    // here, and once granted, the reads that follow see the winner's commit.
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(crate::executor::WRITER_LOCK_KEY)
        .execute(&mut *tx)
        .await?;
    let recorded: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
            .fetch_all(&mut *tx)
            .await?;
    match recorded.as_slice() {
        [] => {}
        [version] if *version == head => {
            // Another pod created the baseline while this one waited.
            tx.commit().await?;
            tracing::debug!(version = head, "PostgreSQL baseline already created");
            return Ok(());
        }
        recorded => {
            return Err(DbError::PostgresMigration {
                reason: format!(
                    "the recorded baseline changed while the cold boot was starting \
                     ({recorded:?}, expected [] or [{head}]); restart the server"
                ),
            });
        }
    }
    let occupied: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM information_schema.tables \
         WHERE table_schema = current_schema() AND table_type = 'BASE TABLE' \
           AND table_name <> '_sqlx_migrations'",
    )
    .fetch_one(&mut *tx)
    .await?;
    if occupied > 0 {
        return Err(DbError::PostgresMigration {
            reason: format!(
                "the schema holds {occupied} tables but no baseline in _sqlx_migrations; \
                 point the server at an empty PostgreSQL database, or restore a Ferrofin one"
            ),
        });
    }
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

/// The SQLite chain applied up to a version, in memory: the source of each
/// translated delta.
struct SqliteChain {
    /// The in-memory SQLite database.
    database: Database,
    /// The last migration applied.
    version: i64,
}

impl SqliteChain {
    /// Opens an empty in-memory database.
    async fn open() -> Result<Self> {
        Ok(Self {
            database: Database::connect_in_memory().await?,
            version: 0,
        })
    }

    /// Applies every migration after [`Self::version`] up to `version`, on
    /// the one connection, with foreign keys off for the table rebuilds (the
    /// same setting the real SQLite migration path uses).
    async fn advance_to(&mut self, version: i64) -> Result<()> {
        let mut conn = self.database.pool().acquire().await?;
        sqlx::query("PRAGMA foreign_keys = OFF")
            .execute(&mut *conn)
            .await?;
        let mut failure = None;
        for migration in crate::database::MIGRATOR
            .iter()
            .filter(|migration| migration.version > self.version && migration.version <= version)
        {
            if let Err(error) = sqlx::raw_sql(migration.sql.clone())
                .execute(&mut *conn)
                .await
            {
                failure = Some(error);
                break;
            }
        }
        sqlx::query("PRAGMA foreign_keys = ON")
            .execute(&mut *conn)
            .await?;
        if let Some(error) = failure {
            return Err(error.into());
        }
        self.version = version;
        Ok(())
    }

    /// The schema the chain has produced so far.
    async fn model(&self) -> Result<crate::pg_schema::Schema> {
        Ok(crate::pg_schema::read_sqlite(self.database.pool()).await?)
    }
}

/// Upgrades a database recorded at `from` to this build's head: one translated
/// structural delta per missing migration, in order, in one transaction that
/// also moves the recorded version.
async fn upgrade(conn: &mut sqlx::PgConnection, from: i64, head: i64) -> Result<()> {
    tracing::info!(
        from,
        head,
        "upgrading the PostgreSQL schema along the SQLite chain"
    );
    let mut chain = SqliteChain::open().await?;
    chain.advance_to(from).await?;

    let mut tx = conn.begin().await?;
    // One row, locked for the upgrade: two pods booting at once serialize
    // here, and the second sees the first one's version after its commit.
    let recorded: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version FOR UPDATE")
            .fetch_all(&mut *tx)
            .await?;
    if recorded.as_slice() == [head] {
        // Another pod finished the same upgrade while this one waited.
        tx.commit().await?;
        return Ok(());
    }
    if recorded.as_slice() != [from] {
        return Err(DbError::PostgresMigration {
            reason: format!(
                "the recorded baseline changed while the upgrade was starting \
                 ({recorded:?}, expected [{from}]); restart the server"
            ),
        });
    }
    let mut recorded_version = from;
    for migration in crate::database::MIGRATOR
        .iter()
        .filter(|migration| migration.version > from)
    {
        chain.advance_to(migration.version).await?;
        let target = chain.model().await?;
        crate::pg_upgrade::converge(&mut tx, &target).await?;
        sqlx::query("UPDATE _sqlx_migrations SET version = $1 WHERE version = $2")
            .bind(migration.version)
            .bind(recorded_version)
            .execute(&mut *tx)
            .await?;
        recorded_version = migration.version;
        tracing::debug!(
            version = migration.version,
            "PostgreSQL schema upgraded one migration"
        );
    }
    // The recorded checksum describes the translated schema the database now
    // has, like the baseline's did when it was written.
    let target = chain.model().await?;
    let checksum = baseline_checksum(&target);
    sqlx::query("UPDATE _sqlx_migrations SET checksum = $1 WHERE version = $2")
        .bind(checksum)
        .bind(head)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    tracing::info!(
        from,
        head,
        "PostgreSQL schema upgraded to this build's head"
    );
    Ok(())
}
