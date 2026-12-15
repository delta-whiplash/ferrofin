//! Backend boundary for [`Database`](crate::Database).
//!
//! Ferrofin runs on SQLite by default and can now open a PostgreSQL handle
//! ([`Database::connect_postgres`](crate::Database::connect_postgres)). This
//! module names the backend and the SQL dialect; the query paths are ported to
//! PostgreSQL one at a time, so an unported path fails loudly rather than
//! answer from an empty database.
//!
//! # SQLite-only knobs used today
//!
//! Everything below is SQLite-specific and is not portable to another backend.
//! It is documented here only; this module does not wrap, rename, or change
//! any of it.
//!
//! - `sqlx::sqlite::SqliteConnectOptions` (`SqliteConnectOptions`), with
//!   `create_if_missing(true)`, `journal_mode=WAL`
//!   (`sqlx::sqlite::SqliteJournalMode::Wal`), `synchronous=NORMAL`
//!   (`sqlx::sqlite::SqliteSynchronous::Normal`), `busy_timeout=30s`,
//!   `PRAGMA mmap_size`, `PRAGMA foreign_keys`, `statement_cache_capacity`,
//!   `foreign_keys=OFF` on the migration connection, `.begin_with(...)`, and
//!   `sqlx::SqlitePool` / `sqlx::SqlitePoolOptions` (`SqlitePool`).
//! - `PRAGMA foreign_key_check`, `PRAGMA integrity_check`,
//!   `PRAGMA table_info`, `PRAGMA index_list`, `PRAGMA index_info`,
//!   `PRAGMA wal_checkpoint`, `PRAGMA wal_checkpoint(PASSIVE)`,
//!   `PRAGMA wal_checkpoint(TRUNCATE)`, `PRAGMA wal_autocheckpoint`,
//!   `PRAGMA optimize`.
//! - `VACUUM`, `VACUUM INTO`.
//! - `sqlite_master`, `temp.sqlite_master`, `_sqlx_migrations`,
//!   `__EFMigrationsHistory`, `__EFMigrationsLock`, `sqlite_stat1`
//!   (and `sqlite_stat4`), `sqlite_sequence`, `AUTOINCREMENT`.
//! - `INSERT OR`, `INSERT OR IGNORE`, `INSERT OR REPLACE`, `COLLATE NOCASE`,
//!   `strftime`, SQLite `PRAGMA`, `BEGIN IMMEDIATE`.
//! - Custom `ferrofin_*` SQL functions (`ferrofin_random`, `ferrofin_*`).
//!
//! `ON CONFLICT`, `ON CONFLICT ... DO UPDATE`, `RETURNING`, `CURRENT_TIMESTAMP`
//! and parts of `COLLATE` are used today, but are not unique to SQLite; this
//! boundary does not claim they are.
//! - Ferrofin-own `Ferrofin*` tables and `FerrofinIX_*` indexes in a
//!   collision-proof namespace; Jellyfin's schema stays pinned byte-equal to
//!   Jellyfin 12.0.
//! - `adopt_jellyfin_database`, `JELLYFIN_GENERATIONS`, `match_generation`,
//!   `jellyfin.db.pre-ferrofin`, `jellyfin.db.pre-*`, `.pre-NNNN`, `.partial`.
//! - `snapshotter`, `checkpointer`, `wal_checkpoints`, `truncate_wal`,
//!   `snapshot_to`, `snapshot_once`.
//! - `export-jellyfin`, `roundtrip`.
//!
//! No ORM is used; queries remain runtime sqlx, no compile-time `query!`.
//! No Postgres support is added in this module.

use std::fmt;

/// The persistence backend behind [`Database`](crate::Database).
///
/// SQLite is the default and the only backend pinned to Jellyfin's schema.
/// PostgreSQL has a handle and a translated schema, but its query paths are
/// still being ported (`docs/investigations/postgres-ha-distributed.md`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DatabaseBackend {
    /// SQLite via sqlx runtime queries.
    Sqlite,
    /// PostgreSQL via sqlx runtime queries.
    Postgres,
}

impl DatabaseBackend {
    /// Canonical short name: `sqlite`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sqlite => "sqlite",
            Self::Postgres => "postgres",
        }
    }

    /// The backend a connection URL names: `sqlite:` (a file or `:memory:`) is
    /// SQLite, `postgres://` and `postgresql://` are PostgreSQL.
    ///
    /// # Errors
    /// [`DbError::UnsupportedDatabaseUrl`] for any other scheme. The error
    /// names the scheme only, never the URL, which may carry a password.
    pub fn from_url(url: &str) -> crate::Result<Self> {
        let trimmed = url.trim();
        if trimmed.starts_with("sqlite:") {
            Ok(Self::Sqlite)
        } else if trimmed.starts_with("postgres://") || trimmed.starts_with("postgresql://") {
            Ok(Self::Postgres)
        } else {
            Err(crate::DbError::UnsupportedDatabaseUrl {
                scheme: trimmed.split(':').next().unwrap_or_default().to_owned(),
            })
        }
    }
}

impl fmt::Display for DatabaseBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// `url` with a PostgreSQL URL's userinfo hidden, for logs and error messages
/// (`postgres://user:password@host/db` → `postgres://<redacted>@host/db`). A
/// SQLite URL, or a PostgreSQL one without userinfo, is returned unchanged:
/// only the authority before the first `/` is inspected, so an `@` in a path
/// or query is left alone.
#[must_use]
pub fn redact_database_url(url: &str) -> String {
    let Some((scheme, rest)) = url
        .split_once("://")
        .filter(|(scheme, _)| *scheme == "postgres" || *scheme == "postgresql")
    else {
        return url.to_owned();
    };
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(end);
    match authority.rsplit_once('@') {
        Some((_, host)) => format!("{scheme}://<redacted>@{host}{tail}"),
        None => url.to_owned(),
    }
}

/// The SQL dialect emitted for a [`DatabaseBackend`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DbDialect {
    /// SQLite dialect.
    Sqlite,
    /// PostgreSQL dialect.
    Postgres,
}

impl DbDialect {
    /// The backend this dialect belongs to.
    #[must_use]
    pub const fn backend(self) -> DatabaseBackend {
        match self {
            Self::Sqlite => DatabaseBackend::Sqlite,
            Self::Postgres => DatabaseBackend::Postgres,
        }
    }

    /// Whether this dialect is SQLite.
    #[must_use]
    pub const fn is_sqlite(self) -> bool {
        matches!(self, Self::Sqlite)
    }
}

impl crate::Database {
    /// The persistence backend this handle was opened for.
    #[must_use]
    pub fn backend(&self) -> DatabaseBackend {
        if self.postgres_pool().is_some() {
            DatabaseBackend::Postgres
        } else {
            DatabaseBackend::Sqlite
        }
    }

    /// The SQL dialect of [`Database::backend`].
    #[must_use]
    pub fn dialect(&self) -> DbDialect {
        match self.backend() {
            DatabaseBackend::Sqlite => DbDialect::Sqlite,
            DatabaseBackend::Postgres => DbDialect::Postgres,
        }
    }

    /// Whether the backend is SQLite.
    #[must_use]
    pub fn is_sqlite(&self) -> bool {
        self.dialect().is_sqlite()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backend_names() {
        assert_eq!(DatabaseBackend::Sqlite.as_str(), "sqlite");
        assert_eq!(DatabaseBackend::Postgres.as_str(), "postgres");
        assert_eq!(DatabaseBackend::Postgres.to_string(), "postgres");
    }

    /// `PG-01`: every accepted URL form, and the typed refusal of another.
    #[test]
    fn backend_from_url_names_the_backend() {
        for url in [
            "sqlite:///srv/ferrofin.db",
            "sqlite:ferrofin.db",
            "sqlite::memory:",
        ] {
            assert_eq!(
                DatabaseBackend::from_url(url).unwrap(),
                DatabaseBackend::Sqlite
            );
        }
        for url in [
            "postgres://u:p@127.0.0.1:5432/d",
            "postgresql://u@h/d",
            "  postgres://u@h/d  ",
        ] {
            assert_eq!(
                DatabaseBackend::from_url(url).unwrap(),
                DatabaseBackend::Postgres
            );
        }
        let err = DatabaseBackend::from_url("mysql://u:secret@h/d").unwrap_err();
        assert_eq!(
            err.to_string(),
            "unsupported database URL scheme `mysql`: use sqlite://, sqlite:, postgres:// or \
             postgresql://"
        );
        // The refusal never repeats the URL, which may carry a password.
        assert!(!err.to_string().contains("secret"));
    }

    /// A PostgreSQL URL's password never reaches a log or an error, and only
    /// the userinfo is hidden.
    #[test]
    fn database_url_redaction_hides_userinfo() {
        assert_eq!(
            redact_database_url("postgres://user:secret@h:5432/db"),
            "postgres://<redacted>@h:5432/db"
        );
        assert_eq!(
            redact_database_url("postgresql://user@h/db?options=x"),
            "postgresql://<redacted>@h/db?options=x"
        );
        // No userinfo: unchanged.
        assert_eq!(redact_database_url("postgres://h/db"), "postgres://h/db");
        // An `@` outside the authority is not userinfo.
        assert_eq!(
            redact_database_url("postgres://h/db@2?opt=@x"),
            "postgres://h/db@2?opt=@x"
        );
        // SQLite paths may hold `@` and are never treated as userinfo.
        assert_eq!(
            redact_database_url("sqlite:///home/u@host/f.db"),
            "sqlite:///home/u@host/f.db"
        );
    }

    #[test]
    fn dialect_backends() {
        assert_eq!(DbDialect::Sqlite.backend(), DatabaseBackend::Sqlite);
        assert!(DbDialect::Sqlite.is_sqlite());
        assert_eq!(DbDialect::Postgres.backend(), DatabaseBackend::Postgres);
        assert!(!DbDialect::Postgres.is_sqlite());
    }

    #[tokio::test]
    async fn database_reports_sqlite_backend() {
        let db = crate::Database::connect_in_memory()
            .await
            .expect("in-memory database");
        assert_eq!(db.backend(), DatabaseBackend::Sqlite);
        assert_eq!(db.dialect(), DbDialect::Sqlite);
        assert!(db.is_sqlite());
    }

    #[tokio::test]
    async fn postgres_handle_reports_postgres_and_refuses_the_sqlite_pool() {
        let Ok(url) = std::env::var("FERROFIN_TEST_DATABASE_URL") else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL probe");
            return;
        };
        let db = crate::Database::connect_postgres(&url)
            .await
            .expect("postgres handle");
        assert_eq!(db.backend(), DatabaseBackend::Postgres);
        assert_eq!(db.dialect(), DbDialect::Postgres);
        assert!(!db.is_sqlite());
        let one: i64 = sqlx::query_scalar("SELECT 1::bigint")
            .fetch_one(db.postgres_pool().expect("pool"))
            .await
            .expect("query");
        assert_eq!(one, 1);
        let refused = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| db.pool()));
        assert!(refused.is_err(), "pool() must refuse a PostgreSQL handle");
        db.can_connect().await.expect("can_connect on PostgreSQL");
        db.truncate_wal()
            .await
            .expect("truncate_wal is a no-op on PostgreSQL");
        assert!(!db.is_closed());
        db.close().await;
        assert!(db.is_closed(), "close() closes the PostgreSQL pool");
    }

    #[tokio::test]
    async fn postgres_schema_is_set_on_every_pooled_connection() {
        use sqlx::{Connection, PgConnection};
        let Ok(url) = std::env::var("FERROFIN_TEST_DATABASE_URL") else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL probe");
            return;
        };
        let mut admin = PgConnection::connect(&url).await.expect("admin connection");
        // A quote in the name on purpose: creating the schema, setting it as
        // the search_path and dropping it all quote it through
        // `quote_ident`, so this round-trips a name the raw interpolation
        // used to break.
        let schema = format!("pool\"_{}", std::process::id());
        for statement in [
            format!(
                "DROP SCHEMA IF EXISTS {} CASCADE",
                crate::pg_schema::quote_ident(&schema)
            ),
            format!("CREATE SCHEMA {}", crate::pg_schema::quote_ident(&schema)),
        ] {
            sqlx::query(sqlx::AssertSqlSafe(statement))
                .execute(&mut admin)
                .await
                .expect("admin statement");
        }
        let db = crate::Database::connect_postgres_in_schema(&url, &schema)
            .await
            .expect("postgres handle");
        let pool = db.postgres_pool().expect("pool");
        // Three concurrent reads force separate pooled connections.
        let (a, b, c) = tokio::join!(
            sqlx::query_scalar::<_, Option<String>>("SELECT current_schema()").fetch_one(pool),
            sqlx::query_scalar::<_, Option<String>>("SELECT current_schema()").fetch_one(pool),
            sqlx::query_scalar::<_, Option<String>>("SELECT current_schema()").fetch_one(pool),
        );
        for result in [a, b, c] {
            assert_eq!(result.expect("query").as_deref(), Some(schema.as_str()));
        }
        drop(db);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP SCHEMA {} CASCADE",
            crate::pg_schema::quote_ident(&schema)
        )))
        .execute(&mut admin)
        .await
        .ok();
    }

    #[tokio::test]
    async fn postgres_snapshot_is_a_restorable_dump() {
        let Ok(url) = std::env::var("FERROFIN_TEST_DATABASE_URL") else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL probe");
            return;
        };
        if std::process::Command::new("pg_dump")
            .arg("--version")
            .output()
            .is_err()
        {
            eprintln!("pg_dump is not installed; skipping the snapshot probe");
            return;
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let db = crate::Database::connect_postgres(&url)
            .await
            .expect("postgres handle");
        let dest = dir.path().join("dump.pg");
        db.snapshot_to(&dest).await.expect("snapshot");
        assert!(dest.exists(), "the dump was written");
        let listed = std::process::Command::new("pg_restore")
            .arg("--list")
            .arg(&dest)
            .output()
            .expect("pg_restore");
        assert!(
            listed.status.success(),
            "{}",
            String::from_utf8_lossy(&listed.stderr)
        );
        db.close().await;
    }
}
