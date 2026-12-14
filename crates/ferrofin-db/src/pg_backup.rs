//! PostgreSQL backup support: the dump `Database::snapshot_to` writes, and
//! restoring it into a database (`PG-07`).
//!
//! A Ferrofin backup archive holds its database entry under the same name on
//! both backends (`data/ferrofin.db`): a SQLite file on SQLite, and on
//! PostgreSQL the `pg_dump --format=custom` archive
//! [`Database::snapshot_to`](crate::Database::snapshot_to) writes. [`restore`]
//! puts that archive back into a PostgreSQL database.

use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::{DbError, Result};

/// The first bytes of a `pg_dump --format=custom` archive.
pub const PG_DUMP_MAGIC: &[u8; 5] = b"PGDMP";

/// The first bytes of every SQLite database file.
pub const SQLITE_MAGIC: &[u8; 16] = b"SQLite format 3\0";

/// What a backup archive's database entry holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DatabaseEntry {
    /// A SQLite database file.
    Sqlite,
    /// A `pg_dump` custom-format archive.
    Postgres,
    /// Neither: an empty, truncated or foreign entry.
    Unknown,
}

impl DatabaseEntry {
    /// What the first bytes of a database entry hold.
    #[must_use]
    pub fn of_header(header: &[u8]) -> Self {
        if header.starts_with(SQLITE_MAGIC) {
            Self::Sqlite
        } else if header.starts_with(PG_DUMP_MAGIC) {
            Self::Postgres
        } else {
            Self::Unknown
        }
    }
}

/// What the database entry at `path` holds, from its first bytes.
///
/// # Errors
/// When `path` cannot be opened or read.
pub fn database_entry(path: &Path) -> std::io::Result<DatabaseEntry> {
    let mut header = [0_u8; 16];
    let mut file = std::fs::File::open(path)?;
    let mut read = 0;
    while read < header.len() {
        match file.read(&mut header[read..])? {
            0 => break,
            n => read += n,
        }
    }
    Ok(DatabaseEntry::of_header(&header[..read]))
}

/// Maps a filesystem failure on `path` onto a tool error.
fn io_error(tool: &'static str, path: &Path) -> impl FnOnce(std::io::Error) -> DbError {
    move |error| DbError::PostgresTool {
        tool,
        reason: format!("{}: {error}", path.display()),
    }
}

/// `path` with `suffix` appended to its file name.
fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

/// The SQL run before the dump: refuse while another client session is
/// connected to the database, then clear the schema it restores into.
///
/// The whole script runs in one `psql --single-transaction`, so the refusal
/// and the restore either both happen or neither does. The check is a
/// best-effort guard against restoring under a running server (the SQLite
/// restore's process lock is the exact equivalent): a session that connects
/// after it is not seen.
const RESTORE_HEADER: &str = "\
DO $ferrofin$
BEGIN
  IF EXISTS (
    SELECT 1 FROM pg_stat_activity
    WHERE datid = (SELECT oid FROM pg_database WHERE datname = current_database())
      AND pid <> pg_backend_pid()
      AND backend_type = 'client backend'
  ) THEN
    RAISE EXCEPTION 'another client is connected to this database; stop every server using it first';
  END IF;
END
$ferrofin$;
DROP SCHEMA IF EXISTS public CASCADE;
";

/// The schema the dump restores into, recreated unless the dump creates it
/// itself (pg_dump 15 and later do not dump the default `public` schema;
/// older ones do).
const CREATE_PUBLIC: &str = "CREATE SCHEMA public;\n";

/// Whether `path` holds `needle`, read in chunks.
fn contains(path: &Path, needle: &[u8]) -> std::io::Result<bool> {
    let mut file = std::fs::File::open(path)?;
    let mut buffer = vec![0_u8; 1 << 16];
    let mut carried = Vec::new();
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            return Ok(false);
        }
        let mut window = carried.clone();
        window.extend_from_slice(&buffer[..read]);
        if window
            .windows(needle.len())
            .any(|candidate| candidate == needle)
        {
            return Ok(true);
        }
        let keep = needle.len().saturating_sub(1).min(window.len());
        carried = window[window.len() - keep..].to_vec();
    }
}

/// Restores the `pg_dump` custom-format archive at `dump` into the database
/// `url` names (`PG-07`).
///
/// The restore is atomic: `pg_restore` first writes the archive as plain SQL,
/// which then runs through `psql --single-transaction` over a script that
/// drops and recreates the `public` schema. A failure at any step rolls the
/// transaction back, leaving the database exactly as it was, and the script
/// refuses up front while another client session is connected to it.
///
/// # Errors
/// [`DbError::PostgresTool`] when the entry is not a `pg_dump` archive, when
/// `pg_restore` or `psql` cannot run or fails (the database is then unchanged),
/// or when a scratch file cannot be written; [`DbError::PostgresTool`] with
/// `psql`'s message when another session holds the database.
pub fn restore(url: &str, dump: &Path) -> Result<()> {
    match database_entry(dump).map_err(io_error("pg_restore", dump))? {
        DatabaseEntry::Postgres => {}
        other => {
            return Err(DbError::PostgresTool {
                tool: "pg_restore",
                reason: format!(
                    "{} holds {other:?}, not a pg_dump custom-format archive; it is not a \
                     PostgreSQL backup",
                    dump.display()
                ),
            });
        }
    }
    let plain = with_suffix(dump, ".restore.sql");
    let script = with_suffix(dump, ".restore-script.sql");
    let result = restore_via(&plain, &script, url, dump);
    let _ = std::fs::remove_file(&plain);
    let _ = std::fs::remove_file(&script);
    result
}

/// [`restore`]'s body, with its scratch files `plain` and `script`.
fn restore_via(plain: &Path, script: &Path, url: &str, dump: &Path) -> Result<()> {
    let restored = Command::new("pg_restore")
        .arg("--no-owner")
        .arg("--no-privileges")
        .arg("--file")
        .arg(plain)
        .arg(dump)
        .output()
        .map_err(|error| DbError::PostgresTool {
            tool: "pg_restore",
            reason: error.to_string(),
        })?;
    if !restored.status.success() {
        return Err(DbError::PostgresTool {
            tool: "pg_restore",
            reason: String::from_utf8_lossy(&restored.stderr).trim().to_owned(),
        });
    }

    write_script(plain, script).map_err(io_error("psql", script))?;

    let restored = Command::new("psql")
        .arg("--dbname")
        .arg(url)
        .arg("--no-psqlrc")
        .arg("--set")
        .arg("ON_ERROR_STOP=1")
        .arg("--single-transaction")
        .arg("--file")
        .arg(script)
        .output()
        .map_err(|error| DbError::PostgresTool {
            tool: "psql",
            reason: error.to_string(),
        })?;
    if !restored.status.success() {
        return Err(DbError::PostgresTool {
            tool: "psql",
            reason: String::from_utf8_lossy(&restored.stderr).trim().to_owned(),
        });
    }
    Ok(())
}

/// Writes the script `psql` runs from the plain SQL at `plain`: the refusal
/// and the schema reset, the schema recreated unless the dump creates it
/// itself (pg_dump before 15 dumps the default `public` schema), then the dump.
fn write_script(plain: &Path, script: &Path) -> std::io::Result<()> {
    let mut out = std::fs::File::create(script)?;
    out.write_all(RESTORE_HEADER.as_bytes())?;
    if !contains(plain, b"CREATE SCHEMA public;")? {
        out.write_all(CREATE_PUBLIC.as_bytes())?;
    }
    let mut sql = std::fs::File::open(plain)?;
    std::io::copy(&mut sql, &mut out)?;
    out.flush()
}

#[cfg(test)]
mod tests {
    use super::{CREATE_PUBLIC, DatabaseEntry, RESTORE_HEADER, database_entry, write_script};

    #[test]
    fn the_database_entry_is_told_apart_by_its_first_bytes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cases = [
            (
                "sqlite",
                b"SQLite format 3\0and the rest".as_slice(),
                DatabaseEntry::Sqlite,
            ),
            (
                "dump",
                b"PGDMP\x01\x10\x00more".as_slice(),
                DatabaseEntry::Postgres,
            ),
            ("short", b"PGD".as_slice(), DatabaseEntry::Unknown),
            ("empty", b"".as_slice(), DatabaseEntry::Unknown),
            (
                "foreign",
                b"not a database".as_slice(),
                DatabaseEntry::Unknown,
            ),
        ];
        for (name, bytes, expected) in cases {
            let path = dir.path().join(name);
            std::fs::write(&path, bytes).expect("write");
            assert_eq!(database_entry(&path).expect(name), expected, "{name}");
        }
        assert!(database_entry(&dir.path().join("missing")).is_err());
    }

    #[test]
    fn the_restore_script_resets_the_schema_then_runs_the_dump() {
        let dir = tempfile::tempdir().expect("tempdir");
        let plain = dir.path().join("plain.sql");
        let script = dir.path().join("script.sql");

        let dump = b"CREATE TABLE public.t (id bigint);\n";
        std::fs::write(&plain, dump).expect("write");
        write_script(&plain, &script).expect("script");
        let written = std::fs::read_to_string(&script).expect("read");
        assert!(written.starts_with(RESTORE_HEADER), "{written}");
        assert!(written.contains(CREATE_PUBLIC), "{written}");
        assert!(
            written.ends_with(std::str::from_utf8(dump).unwrap()),
            "{written}"
        );

        // A dump that creates the schema itself (pg_dump before 15) is not
        // given a second one.
        let dump = b"CREATE SCHEMA public;\nCREATE TABLE public.t (id bigint);\n";
        std::fs::write(&plain, dump).expect("write");
        write_script(&plain, &script).expect("script");
        let written = std::fs::read_to_string(&script).expect("read");
        assert_eq!(
            written.matches("CREATE SCHEMA public;").count(),
            1,
            "{written}"
        );
    }
}
