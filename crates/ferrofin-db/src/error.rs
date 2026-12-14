//! Error type for the `ferrofin-db` persistence layer.

use thiserror::Error;

/// Errors returned by the `ferrofin-db` SQLite layer.
///
/// Wraps the underlying [`sqlx::Error`] (connection, query, and pool
/// failures) and [`sqlx::migrate::MigrateError`] (schema-migration
/// failures), plus a variant for values read from the database that do not
/// map onto a known enum discriminant.
#[derive(Debug, Error)]
pub enum DbError {
    /// Two existing accounts would share the same invariant username key.
    #[error(
        "username normalization collision between accounts {first:?} and {second:?}; resolve their names in the original server and retry migration; accounts were not merged"
    )]
    UsernameCollision {
        /// First account ID and displayed name.
        first: (String, String),
        /// Second account ID and displayed name.
        second: (String, String),
    },

    /// A `sqlx` connection, pool, or query error.
    #[error("database error: {0}")]
    Sqlx(#[from] sqlx::Error),

    /// A database URL names a backend Ferrofin does not have.
    #[error(
        "unsupported database URL scheme `{scheme}`: use sqlite://, sqlite:, postgres:// or postgresql://"
    )]
    UnsupportedDatabaseUrl {
        /// The scheme the URL starts with, e.g. `mysql`.
        scheme: String,
    },

    /// Another process already has this SQLite database open (`HA-17`).
    #[error(
        "the SQLite database {path} is already open in another process ({holder}); \
         stop it first, or run several replicas on PostgreSQL"
    )]
    AlreadyOpen {
        /// The database file.
        path: String,
        /// Who holds it: the pid and host written by the first opener.
        holder: String,
    },

    /// A migration failed to apply.
    #[error("migration error: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),

    /// The PostgreSQL schema cannot be baselined or served by this build
    /// (`PG-05`).
    #[error("PostgreSQL migration refused: {reason}")]
    PostgresMigration {
        /// Why, with the way forward.
        reason: String,
    },

    /// A PostgreSQL boot integrity check failed (`PG-06`): the live schema is
    /// not the one this build expects, or a constraint was left unvalidated.
    /// Dangling foreign-key rows are reported by [`DbError::MigrationIntegrity`]
    /// instead, the same error the SQLite path raises.
    #[error("PostgreSQL integrity check failed: {reason}")]
    PostgresIntegrity {
        /// What differs or was not checked.
        reason: String,
    },

    /// A PostgreSQL backup tool (`pg_dump`, `pg_restore` or `psql`) could not
    /// run, or failed (`PG-07`).
    #[error("{tool} failed: {reason}")]
    PostgresTool {
        /// The program that failed.
        tool: &'static str,
        /// What it reported, or why it could not be started.
        reason: String,
    },

    /// A row could not be transferred between SQLite and PostgreSQL (`RT-06`).
    #[error(transparent)]
    Transfer(#[from] crate::transfer::TransferError),

    /// A whole-database copy produced a file that fails its own checks
    /// (`RT-02`, `RT-03`).
    #[error("the copied database is not consistent: {reason}")]
    CopyInconsistent {
        /// Which check failed, and what it reported.
        reason: String,
    },

    /// A stored integer did not correspond to any variant of the named enum.
    #[error("invalid discriminant {value} for enum `{enum_name}`")]
    InvalidEnumValue {
        /// The enum whose conversion failed.
        enum_name: &'static str,
        /// The out-of-range integer read from the database.
        value: i32,
    },

    /// An existing Jellyfin database could not be adopted (wrong schema
    /// generation). The database is left untouched.
    #[error("cannot adopt this Jellyfin database: {reason}")]
    UnsupportedJellyfinDatabase {
        /// Why adoption was refused, with the supported-version statement.
        reason: String,
    },

    /// The database holds dangling foreign-key references after the migration
    /// chain ran (SQLite's `foreign_key_check`, or the PostgreSQL per-constraint
    /// check, reported violations). They may pre-date this boot or come from a
    /// migration. The database is not opened. On SQLite, when the boot that
    /// applied the migrations snapshotted the file first (`<db>.pre-NNNN`,
    /// which a failed boot keeps), that copy is the one to restore; there is
    /// none when nothing was pending or the copy could not be written.
    #[error(
        "database has {violations} foreign-key violation(s) after migrating ({tables}); database not opened"
    )]
    MigrationIntegrity {
        /// The number of `foreign_key_check` rows reported.
        violations: usize,
        /// The violations per `child → parent` table pair, e.g. `UserData → Users: 3`.
        tables: String,
    },

    /// A database snapshot (the adoption copy, the one kept before a
    /// table-rebuilding migration, or a boot repair's) could not be written,
    /// flushed or renamed into place.
    #[error("failed to write database backup `{path}`: {source}")]
    Backup {
        /// The destination the snapshot was being copied to.
        path: String,
        /// The underlying filesystem failure.
        source: std::io::Error,
    },

    /// An export of a data directory (`ferrofin-server export-jellyfin`) could
    /// not read a source file or write its copy.
    #[error("export failed at `{path}`: {source}")]
    Export {
        /// The file or directory being read or written.
        path: String,
        /// The underlying filesystem failure.
        source: std::io::Error,
    },

    /// The source data directory was not the same after an export as before
    /// it, so the export cannot vouch for having left it untouched, nor for its
    /// output being a copy of one state of it.
    #[error(
        "the source data directory changed during the export, so its output cannot be trusted; changed: {}",
        .changed.join(", ")
    )]
    ExportSourceChanged {
        /// Each path that was added, removed or changed: relative to the
        /// source, or absolute for a file SQLite keeps beside a database
        /// that a link puts outside it.
        changed: Vec<String>,
    },

    /// An export (`ferrofin-server export-jellyfin`) refused to run, because
    /// completing it would be unsafe or meaningless; the reason names why.
    #[error("the export is refused: {reason}")]
    ExportRefused {
        /// What made the export unsafe or meaningless.
        reason: String,
    },
}

/// Convenient result alias for fallible `ferrofin-db` operations.
pub type Result<T> = std::result::Result<T, DbError>;
