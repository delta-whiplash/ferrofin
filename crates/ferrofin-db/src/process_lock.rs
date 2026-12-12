//! The exclusive SQLite file lock (`HA-17`): one process per database file.
//!
//! SQLite's own locks protect a file from concurrent writers, but not from two
//! servers running one database: each keeps its own in-memory state, migrations
//! and one-shot repairs race, and a WAL index cannot be shared across nodes.
//! So the first opener takes an exclusive advisory lock on a sidecar
//! `<database>.ferrofin-lock` file and writes its pid there; a second process
//! fails with [`DbError::AlreadyOpen`](crate::DbError::AlreadyOpen) naming the
//! holder. The lock is released by the OS when the process dies, however it
//! dies.
//!
//! Within one process the lock is shared: SQLite serves several handles on one
//! file from one process fine, and the server's restarts reopen the same file.

use std::collections::HashMap;
use std::fs::File;
use std::io::{Read as _, Seek as _, SeekFrom, Write as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use crate::{DbError, Result};

/// A held exclusive lock on one SQLite database file, kept for the process's
/// lifetime (see [`acquire`]).
#[derive(Debug)]
pub struct ProcessLock {
    _file: File,
}

/// The locks this process holds, by canonical database path.
fn held() -> &'static Mutex<HashMap<PathBuf, Arc<ProcessLock>>> {
    static HELD: std::sync::OnceLock<Mutex<HashMap<PathBuf, Arc<ProcessLock>>>> =
        std::sync::OnceLock::new();
    HELD.get_or_init(|| Mutex::new(HashMap::new()))
}

/// The sidecar file carrying the lock and the holder's description.
fn lock_path(database: &Path) -> PathBuf {
    let mut path = database.as_os_str().to_owned();
    path.push(".ferrofin-lock");
    PathBuf::from(path)
}

/// Locks `database` for this process, or reports the process that holds it.
///
/// The lock lives in a process-global table, so a second [`Database`] on the
/// same file in this process shares it, and it is not released when one handle
/// closes: only process exit releases it.
///
/// [`Database`]: crate::Database
///
/// # Errors
/// [`DbError::AlreadyOpen`](crate::DbError::AlreadyOpen) when another process
/// holds the file, or an I/O error on the sidecar.
pub fn acquire(database: &Path) -> Result<Arc<ProcessLock>> {
    // The file may not exist yet: canonicalise its directory, so two processes
    // given the same path agree on the key either way.
    let path = match std::fs::canonicalize(database) {
        Ok(path) => path,
        Err(_) => match (database.parent(), database.file_name()) {
            (Some(directory), Some(name)) => std::fs::canonicalize(directory)
                .map_or_else(|_| database.to_path_buf(), |directory| directory.join(name)),
            _ => database.to_path_buf(),
        },
    };
    let mut held = held().lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(lock) = held.get(&path) {
        return Ok(Arc::clone(lock));
    }
    let sidecar = lock_path(&path);
    let mut file = File::options()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&sidecar)
        .map_err(|err| {
            DbError::Sqlx(sqlx::Error::Io(std::io::Error::new(
                err.kind(),
                format!("open {}: {err}", sidecar.display()),
            )))
        })?;
    if file.try_lock().is_err() {
        let mut holder = String::new();
        let _ = file.read_to_string(&mut holder);
        let holder = holder.trim();
        return Err(DbError::AlreadyOpen {
            path: path.display().to_string(),
            holder: if holder.is_empty() {
                "another process".to_owned()
            } else {
                holder.to_owned()
            },
        });
    }
    let _ = file.set_len(0);
    let _ = file.seek(SeekFrom::Start(0));
    let _ = write!(
        file,
        "pid {} of {}",
        std::process::id(),
        std::env::var("HOSTNAME").unwrap_or_else(|_| "this host".to_owned())
    );
    let _ = file.flush();
    let lock = Arc::new(ProcessLock { _file: file });
    held.insert(path, Arc::clone(&lock));
    Ok(lock)
}
