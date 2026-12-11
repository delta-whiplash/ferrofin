//! The per-key configuration write lock.
//!
//! Configuration documents live in files on the shared data volume, so two
//! pods writing at once can lose one write. A write now takes a row lock on the
//! document's key in `FerrofinConfigVersions` for the whole
//! read-validate-write-publish sequence (`HA-09`): the lock is a row, so a crash
//! releases it with the connection, and different keys are different rows and
//! never block each other. The version is bumped in the same transaction, and
//! on PostgreSQL a `config` invalidation is published on the bus so every pod
//! reloads its snapshot.
//!
//! On SQLite the existing process-wide configuration lock remains in charge of
//! the file write; the single writer connection already serialises the
//! transactions, so the key row is only the version.

use ferrofin_db::Database;
use ferrofin_db::cluster;
use ferrofin_db::executor::DbTransaction;

use crate::ClusterError;
use crate::messaging;

/// One held configuration write: the transaction owns the key's row lock until
/// it is committed or rolled back.
#[derive(Debug)]
pub struct KeyWrite {
    key: String,
    version: i64,
    transaction: DbTransaction,
}

impl KeyWrite {
    /// Starts a write of `key`: creates its version row and locks it. Waits
    /// while another pod holds it.
    ///
    /// # Errors
    /// A database error.
    pub async fn begin(db: &Database, key: &str) -> Result<Self, ClusterError> {
        let mut transaction = db.begin().await?;
        cluster::ensure_config_version(&mut transaction, key).await?;
        let version = cluster::lock_config_version(&mut transaction, key).await?;
        Ok(Self {
            key: key.to_owned(),
            version,
            transaction,
        })
    }

    /// The version read under the lock.
    #[must_use]
    pub fn version(&self) -> i64 {
        self.version
    }

    /// The key this write holds.
    #[must_use]
    pub fn key(&self) -> &str {
        &self.key
    }

    /// The transaction the document write goes through.
    pub fn transaction(&mut self) -> &mut DbTransaction {
        &mut self.transaction
    }

    /// Bumps the version, publishes the invalidation on PostgreSQL, and
    /// commits. Returns the new version.
    ///
    /// # Errors
    /// A database error; the transaction is then left to roll back.
    pub async fn commit(mut self, updated_by: Option<&str>) -> Result<i64, ClusterError> {
        let version =
            cluster::bump_config_version(&mut self.transaction, &self.key, updated_by).await?;
        if self.transaction.dialect() == ferrofin_db::backend::DbDialect::Postgres {
            let payload = messaging::Envelope::new("invalidate")
                .with("cache", "config")
                .with("key", self.key.clone())
                .with("generation", version)
                .payload()?;
            cluster::publish(
                &mut self.transaction,
                "config",
                Some(&self.key),
                &payload,
                messaging::DEFAULT_RETENTION_MS,
            )
            .await?;
        }
        self.transaction.commit().await?;
        Ok(version)
    }

    /// Releases the key without changing anything.
    ///
    /// # Errors
    /// A database error.
    pub async fn rollback(self) -> Result<(), ClusterError> {
        self.transaction.rollback().await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ferrofin_db::Database;

    use super::KeyWrite;

    async fn migrated() -> Database {
        let db = Database::connect_in_memory().await.expect("sqlite");
        db.run_migrations().await.expect("migrate");
        db
    }

    #[tokio::test]
    async fn a_key_write_holds_its_key_until_it_commits() {
        let db = migrated().await;
        let first = KeyWrite::begin(&db, "system.xml").await.expect("begin");
        assert_eq!(first.version(), 0);
        let (acquired, mut waiting) = tokio::sync::oneshot::channel();
        let waiter_db = db.clone();
        let waiter = tokio::spawn(async move {
            let write = KeyWrite::begin(&waiter_db, "system.xml")
                .await
                .expect("second begin");
            let version = write.version();
            acquired.send(version).expect("receiver");
            write.rollback().await.expect("rollback");
        });
        // The second write cannot pass the held transaction; the timeout is
        // what proves it waited.
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut waiting)
                .await
                .is_err(),
            "the key was not held"
        );
        assert_eq!(first.commit(None).await.expect("commit"), 1);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), waiting)
                .await
                .expect("released")
                .expect("version"),
            1
        );
        tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("waiter")
            .expect("task");
    }
}
