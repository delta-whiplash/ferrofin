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

/// How a libpq command-line tool reaches the database a URL names: the
/// non-secret connection details as `--host`/`--port`/`--user`/`--dbname`
/// argument pairs, and everything else — the password above all — as
/// environment variables libpq reads (`PGPASSWORD`, `PGSSLMODE`, …).
///
/// The password never appears in `args`: a child's argv is world-readable
/// through `/proc/<pid>/cmdline` for as long as the tool runs, while its
/// environment is not. Host, port, user and database stay in argv because
/// they are not secret and seeing them there helps survive a stuck dump.
pub(crate) struct PgToolConnection {
    /// `--host`/`--port`/`--user`/`--dbname` argument pairs, in that order,
    /// each included only when the URL's parsed options carry it.
    pub(crate) args: Vec<String>,
    /// `(name, value)` environment pairs for the child process, in the
    /// order they should be set.
    pub(crate) env: Vec<(String, String)>,
}

/// Splits the PostgreSQL `url` into the argv/env pieces of a libpq tool
/// invocation ([`PgToolConnection`]).
///
/// [`sqlx::postgres::PgConnectOptions`] parses the URL — it percent-decodes
/// the user, host and database and resolves `host`/`port`/`user`/`dbname`
/// query parameters — but sqlx 0.9 exposes no password getter, so the
/// password is taken from the URL text itself (userinfo, or the `password`
/// query parameter sqlx also accepts), mirroring sqlx's own precedence and
/// decoding. A URL with no password sets no `PGPASSWORD`: the child simply
/// inherits this process's environment and `~/.pgpass`, exactly as libpq
/// would have with the URL.
///
/// # Errors
/// [`sqlx::Error::Configuration`] when `url` is not a parseable PostgreSQL
/// URL (the message names no part of the URL).
pub(crate) fn pg_tool_connection(url: &str) -> std::result::Result<PgToolConnection, sqlx::Error> {
    use std::str::FromStr as _;

    let options = sqlx::postgres::PgConnectOptions::from_str(url)?;
    let host = options.get_socket().map_or_else(
        || options.get_host().to_owned(),
        |socket| socket.to_string_lossy().into_owned(),
    );

    let mut args = Vec::new();
    if !host.is_empty() {
        args.push("--host".to_owned());
        args.push(host);
    }
    args.push("--port".to_owned());
    args.push(options.get_port().to_string());
    if !options.get_username().is_empty() {
        args.push("--user".to_owned());
        args.push(options.get_username().to_owned());
    }
    if let Some(database) = options.get_database() {
        args.push("--dbname".to_owned());
        args.push(database.to_owned());
    }

    let mut env: Vec<(String, String)> = Vec::new();
    if let Some(password) = url_password(url) {
        env.push(("PGPASSWORD".to_owned(), password));
    }
    // The parsed mode already reflects the URL and this process's
    // environment, so stating it keeps an explicit `sslmode=` in the URL
    // effective for the tool.
    env.push((
        "PGSSLMODE".to_owned(),
        match options.get_ssl_mode() {
            sqlx::postgres::PgSslMode::Disable => "disable",
            sqlx::postgres::PgSslMode::Allow => "allow",
            sqlx::postgres::PgSslMode::Prefer => "prefer",
            sqlx::postgres::PgSslMode::Require => "require",
            sqlx::postgres::PgSslMode::VerifyCa => "verify-ca",
            sqlx::postgres::PgSslMode::VerifyFull => "verify-full",
        }
        .to_owned(),
    ));
    if let Some(application_name) = options.get_application_name() {
        env.push(("PGAPPNAME".to_owned(), application_name.to_owned()));
    }
    if let Some(ssl_root_cert) = query_value(url, &["sslrootcert", "ssl-root-cert", "ssl-ca"]) {
        env.push(("PGSSLROOTCERT".to_owned(), ssl_root_cert));
    }
    if let Some(ssl_cert) = query_value(url, &["sslcert", "ssl-cert"]) {
        env.push(("PGSSLCERT".to_owned(), ssl_cert));
    }
    if let Some(ssl_key) = query_value(url, &["sslkey", "ssl-key"]) {
        env.push(("PGSSLKEY".to_owned(), ssl_key));
    }
    if let Some(tool_options) = options.get_options() {
        env.push(("PGOPTIONS".to_owned(), tool_options.to_owned()));
    }

    Ok(PgToolConnection { args, env })
}

/// The password `url` carries, percent-decoded: the `password` query
/// parameter when there is one (sqlx applies query parameters after the
/// userinfo, so it wins), else the userinfo password before the last `@`
/// of the authority, as the `url` crate reads it.
fn url_password(url: &str) -> Option<String> {
    if let Some(password) = query_value(url, &["password"]) {
        return Some(password);
    }
    let rest = url.split_once("://")?.1;
    let authority = rest.split(['/', '?', '#']).next()?;
    let userinfo = authority.rsplit_once('@')?.0;
    let password = userinfo.split_once(':')?.1;
    Some(percent_decode(password, false))
}

/// The last value query parameter `keys` names in `url`, form-decoded
/// (`+` is a space, as in a query string), mirroring sqlx's scan.
fn query_value(url: &str, keys: &[&str]) -> Option<String> {
    let query = url.split_once('?')?.1;
    let query = query.split('#').next().unwrap_or(query);
    let mut found = None;
    for pair in query.split('&') {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        if keys
            .iter()
            .any(|candidate| *candidate == percent_decode(key, true))
        {
            found = Some(percent_decode(value, true));
        }
    }
    found
}

/// `input` with `%XX` escapes decoded (and `+` read as a space when
/// `plus_as_space`, for query values). A `%` not followed by two hex
/// digits stays literal; the result is read as UTF-8 lossily, which a URL
/// sqlx already connected with cannot trip in practice.
fn percent_decode(input: &str, plus_as_space: bool) -> String {
    let bytes = input.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        let escaped = byte == b'%'
            && index + 2 < bytes.len()
            && hex_value(bytes[index + 1]).is_some()
            && hex_value(bytes[index + 2]).is_some();
        if escaped {
            let high = hex_value(bytes[index + 1]).expect("checked above");
            let low = hex_value(bytes[index + 2]).expect("checked above");
            decoded.push(high << 4 | low);
            index += 3;
        } else if byte == b'+' && plus_as_space {
            decoded.push(b' ');
            index += 1;
        } else {
            decoded.push(byte);
            index += 1;
        }
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

/// The value of a hexadecimal digit, or `None` for any other byte.
fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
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

    // The password rides in the environment, never in argv (readable
    // through /proc while the child runs): `pg_tool_connection` splits it
    // out of `url`.
    let connection = pg_tool_connection(url).map_err(|error| DbError::PostgresTool {
        tool: "psql",
        reason: error.to_string(),
    })?;
    let mut psql = Command::new("psql");
    psql.args(&connection.args).envs(connection.env);
    let restored = psql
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
    use super::{
        CREATE_PUBLIC, DatabaseEntry, RESTORE_HEADER, database_entry, pg_tool_connection,
        write_script,
    };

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

    /// The password reaches a libpq tool through `PGPASSWORD` and nowhere
    /// in its argv, where any local user could read it from `/proc` while
    /// the tool runs. Host, port, user and database stay visible in argv.
    #[test]
    fn the_password_goes_to_the_environment_never_the_argv() {
        let connection =
            pg_tool_connection("postgres://ferrofin:s3cret@db.example.com:55432/ferrofin")
                .expect("parse");

        assert_eq!(
            connection.args,
            [
                "--host",
                "db.example.com",
                "--port",
                "55432",
                "--user",
                "ferrofin",
                "--dbname",
                "ferrofin",
            ],
            "args: {:?}",
            connection.args
        );
        for arg in &connection.args {
            assert!(!arg.contains("s3cret"), "password leaked into argv: {arg}");
        }
        assert!(
            connection
                .env
                .iter()
                .any(|(name, value)| name == "PGPASSWORD" && value == "s3cret"),
            "env: {:?}",
            connection.env
        );
    }

    /// Percent-encoding is decoded for the environment (`%40` is `@`,
    /// `%3A` is `:`) and the encoded or decoded secret appears in no argv
    /// element. An unencoded `@` in the password ends at the last `@` of
    /// the authority, as the `url` crate reads it.
    #[test]
    fn an_encoded_password_is_decoded_into_the_environment_only() {
        let connection =
            pg_tool_connection("postgres://user:p%40ss%3Aw%25rd@host/db").expect("parse");
        assert!(
            connection
                .env
                .iter()
                .any(|(name, value)| name == "PGPASSWORD" && value == "p@ss:w%rd"),
            "env: {:?}",
            connection.env
        );
        for arg in &connection.args {
            assert!(!arg.contains("p%40ss"), "encoded password in argv: {arg}");
            assert!(!arg.contains("p@ss"), "decoded password in argv: {arg}");
        }

        let connection = pg_tool_connection("postgres://user:p@ss@host:5432/db").expect("parse");
        assert!(
            connection
                .env
                .iter()
                .any(|(name, value)| name == "PGPASSWORD" && value == "p@ss"),
            "env: {:?}",
            connection.env
        );
        assert!(
            connection
                .args
                .iter()
                .all(|arg| !arg.contains("p@ss") && !arg.contains("p%40ss")),
            "args: {:?}",
            connection.args
        );
    }

    /// A URL without a password sets no `PGPASSWORD` — the child inherits
    /// this process's environment and `~/.pgpass`, as libpq would — and a
    /// `password=` query parameter (which sqlx accepts, and applies after
    /// the userinfo) is form-decoded into the environment. An explicit
    /// `sslmode=` survives as `PGSSLMODE`.
    #[test]
    fn a_passwordless_url_sets_no_password_env() {
        let connection = pg_tool_connection("postgres://user@host/db").expect("parse");
        assert!(
            connection.env.iter().all(|(name, _)| name != "PGPASSWORD"),
            "env: {:?}",
            connection.env
        );
        assert_eq!(
            connection.args,
            [
                "--host", "host", "--port", "5432", "--user", "user", "--dbname", "db"
            ],
            "args: {:?}",
            connection.args
        );

        let connection =
            pg_tool_connection("postgres://user@host/db?sslmode=require&password=a+b%20c")
                .expect("parse");
        assert!(
            connection
                .env
                .iter()
                .any(|(name, value)| name == "PGPASSWORD" && value == "a b c"),
            "env: {:?}",
            connection.env
        );
        assert!(
            connection
                .env
                .iter()
                .any(|(name, value)| name == "PGSSLMODE" && value == "require"),
            "env: {:?}",
            connection.env
        );
        assert!(
            connection
                .args
                .iter()
                .all(|arg| !arg.contains("a b c") && !arg.contains("password")),
            "args: {:?}",
            connection.args
        );
    }

    /// A Unix-socket URL carries its socket directory as the host; one
    /// naming no host gets sqlx's default host.
    #[test]
    fn a_socket_url_passes_its_directory_as_the_host() {
        let connection =
            pg_tool_connection("postgres://user:pw@localhost/db?host=/var/run/postgresql")
                .expect("parse");
        assert!(
            connection
                .args
                .windows(2)
                .any(|pair| { pair[0] == "--host" && pair[1] == "/var/run/postgresql" }),
            "args: {:?}",
            connection.args
        );
        assert!(
            connection.args.iter().all(|arg| !arg.contains("pw")),
            "{:?}",
            connection.args
        );

        // A URL naming no host at all gets sqlx's own default host, the
        // same target the pool connects to.
        let connection = pg_tool_connection("postgres:///db").expect("parse");
        assert!(
            connection
                .args
                .windows(2)
                .any(|pair| pair[0] == "--host" && pair[1] == "localhost"),
            "args: {:?}",
            connection.args
        );
        assert!(
            connection
                .args
                .windows(2)
                .any(|pair| pair[0] == "--dbname" && pair[1] == "db"),
            "args: {:?}",
            connection.args
        );
    }
}
