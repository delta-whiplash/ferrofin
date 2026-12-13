//! Pod presence: who is in the cluster, in which role.
//!
//! A row in `FerrofinInstances` is presence, not ownership (leases decide
//! that). Each pod registers itself, heartbeats, and is presumed gone once its
//! deadline passes - all on the database clock, so a pod with a skewed clock is
//! neither kept alive nor evicted by it (`HA-10`, `HA-15`). Readiness and the
//! drain code use it to tell "pod gone" from "pod paused", and the rolling
//! update observes it.

use std::sync::RwLock;
use std::time::Duration;

use ferrofin_db::Database;
use ferrofin_db::cluster::InstanceRow;

use crate::ClusterError;

/// How long a pod's presence lasts without a heartbeat.
pub const DEFAULT_TTL: Duration = Duration::from_secs(30);
/// How often a pod heartbeats.
pub const DEFAULT_HEARTBEAT_EVERY: Duration = Duration::from_secs(10);

/// The lifecycle role of a pod (`Starting -> Serving -> Draining`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstanceRole {
    /// Booting, not ready to serve.
    Starting,
    /// Serving requests.
    Serving,
    /// Shutting down; no new work.
    Draining,
}

impl InstanceRole {
    /// The value stored in `FerrofinInstances.Role`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Serving => "serving",
            Self::Draining => "draining",
        }
    }
}

/// Who this process is: a random id per process, the pod name and the version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceIdentity {
    /// The random id, the key of every row this pod owns.
    pub id: String,
    /// `HOSTNAME`, when set.
    pub pod_name: Option<String>,
    /// The service version.
    pub version: String,
}

impl InstanceIdentity {
    /// A fresh identity, with a new random id and `HOSTNAME` if the environment
    /// has one.
    #[must_use]
    pub fn new(version: impl Into<String>) -> Self {
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            pod_name: std::env::var("HOSTNAME").ok(),
            version: version.into(),
        }
    }
}

/// This pod's presence row and role.
#[derive(Debug)]
pub struct InstanceRegistry {
    db: Database,
    identity: InstanceIdentity,
    role: RwLock<InstanceRole>,
    ttl_ms: i64,
    /// What this pod can transcode with and its slot caps, as the row stores
    /// them (`Capabilities` is the JSON form of the traits'
    /// `TranscodeCapabilities`). `None` leaves the column defaults.
    capabilities: Option<(String, i64, i64)>,
}

impl InstanceRegistry {
    /// A registry for `identity`, starting in [`InstanceRole::Starting`].
    #[must_use]
    pub fn new(db: Database, identity: InstanceIdentity) -> Self {
        Self {
            db,
            identity,
            role: RwLock::new(InstanceRole::Starting),
            ttl_ms: i64::try_from(DEFAULT_TTL.as_millis()).unwrap_or(i64::MAX),
            capabilities: None,
        }
    }

    /// Changes the presence TTL.
    #[must_use]
    pub fn with_ttl(mut self, ttl: Duration) -> Self {
        self.ttl_ms = i64::try_from(ttl.as_millis()).unwrap_or(i64::MAX);
        self
    }

    /// Records what this pod can transcode with and its slot caps: the JSON
    /// form of the media-encoding traits' `TranscodeCapabilities`, the maximum
    /// concurrent transcodes, and the hardware subset (`0` = no separate cap).
    /// Written once, by [`Self::register`], and never changed by a heartbeat.
    #[must_use]
    pub fn with_capabilities(
        mut self,
        capabilities: String,
        max_jobs: i64,
        max_hw_jobs: i64,
    ) -> Self {
        self.capabilities = Some((capabilities, max_jobs, max_hw_jobs));
        self
    }

    /// This pod's id.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.identity.id
    }

    /// The identity this registry writes.
    #[must_use]
    pub fn identity(&self) -> &InstanceIdentity {
        &self.identity
    }

    /// The local role, held for the readiness check.
    #[must_use]
    pub fn role(&self) -> InstanceRole {
        *self
            .role
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Sets the local role and returns it.
    pub fn set_role(&self, role: InstanceRole) -> InstanceRole {
        *self
            .role
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = role;
        role
    }

    /// Writes (or refreshes) this pod's presence row, with its current role.
    ///
    /// # Errors
    /// A database error.
    pub async fn register(&self) -> Result<(), ClusterError> {
        let mut connection = self.db.acquire().await?;
        ferrofin_db::cluster::register_instance(
            &mut connection,
            &self.identity.id,
            self.identity.pod_name.as_deref(),
            &self.identity.version,
            self.role().as_str(),
            self.ttl_ms,
        )
        .await?;
        if let Some((capabilities, max_jobs, max_hw_jobs)) = &self.capabilities {
            ferrofin_db::cluster::set_instance_capabilities(
                &mut connection,
                &self.identity.id,
                capabilities,
                *max_jobs,
                *max_hw_jobs,
            )
            .await?;
        }
        Ok(())
    }

    /// Refreshes the heartbeat and role; zero rows means the row is gone.
    ///
    /// # Errors
    /// A database error.
    pub async fn heartbeat(&self) -> Result<u64, ClusterError> {
        let mut connection = self.db.acquire().await?;
        Ok(ferrofin_db::cluster::heartbeat_instance(
            &mut connection,
            &self.identity.id,
            self.role().as_str(),
            self.ttl_ms,
        )
        .await?)
    }

    /// Removes this pod's row on a clean shutdown.
    ///
    /// # Errors
    /// A database error.
    pub async fn deregister(&self) -> Result<u64, ClusterError> {
        let mut connection = self.db.acquire().await?;
        Ok(ferrofin_db::cluster::remove_instance(&mut connection, &self.identity.id).await?)
    }

    /// The pods whose presence has not expired.
    ///
    /// # Errors
    /// A database error.
    pub async fn live(&self) -> Result<Vec<InstanceRow>, ClusterError> {
        let mut connection = self.db.acquire().await?;
        Ok(ferrofin_db::cluster::live_instances(&mut connection).await?)
    }

    /// Deletes expired presence rows.
    ///
    /// # Errors
    /// A database error.
    pub async fn prune(&self) -> Result<u64, ClusterError> {
        let mut connection = self.db.acquire().await?;
        Ok(ferrofin_db::cluster::prune_instances(&mut connection).await?)
    }

    /// Heartbeats every `every` until `shutdown` resolves, pruning expired rows
    /// as it goes.
    ///
    /// # Errors
    /// A database error.
    pub async fn run_heartbeat<F>(&self, every: Duration, shutdown: F) -> Result<(), ClusterError>
    where
        F: std::future::Future<Output = ()>,
    {
        let mut shutdown = std::pin::pin!(shutdown);
        let mut ticker = tokio::time::interval(every);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = &mut shutdown => return Ok(()),
                _ = ticker.tick() => {
                    self.register().await?;
                    self.prune().await?;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ferrofin_db::Database;
    use ferrofin_db::dialect::Sql;

    use super::{InstanceIdentity, InstanceRegistry, InstanceRole};

    async fn migrated() -> Database {
        let db = Database::connect_in_memory().await.expect("sqlite");
        db.run_migrations().await.expect("migrate");
        db
    }

    #[test]
    fn roles_are_their_stored_names() {
        assert_eq!(InstanceRole::Starting.as_str(), "starting");
        assert_eq!(InstanceRole::Serving.as_str(), "serving");
        assert_eq!(InstanceRole::Draining.as_str(), "draining");
    }

    #[tokio::test]
    async fn presence_is_a_row_that_expires_on_the_database_clock() {
        let db = migrated().await;
        let registry = InstanceRegistry::new(
            db.clone(),
            InstanceIdentity {
                id: "pod-a".to_owned(),
                pod_name: Some("alpha".to_owned()),
                version: "0.4.1".to_owned(),
            },
        );
        assert_eq!(registry.role(), InstanceRole::Starting);
        registry.register().await.expect("register");
        registry.set_role(InstanceRole::Serving);
        assert_eq!(registry.heartbeat().await.expect("heartbeat"), 1);

        let live = registry.live().await.expect("live");
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].id, "pod-a");
        assert_eq!(live[0].pod_name.as_deref(), Some("alpha"));
        assert_eq!(live[0].role, "serving");
        let started = live[0].started_at_ms;

        // A heartbeat keeps the start and refreshes the deadline.
        registry.heartbeat().await.expect("heartbeat");
        let live = registry.live().await.expect("live");
        assert_eq!(live[0].started_at_ms, started);

        // Expiry is a column, so a test injects it instead of sleeping.
        let mut connection = db.acquire().await.expect("acquire");
        let now = ferrofin_db::dialect::now_ms(connection.dialect());
        connection
            .execute(&Sql::new(format!(
                r#"UPDATE "FerrofinInstances" SET "ExpiresAtMs" = {now} - 1"#
            )))
            .await
            .expect("expire");
        drop(connection);
        assert!(
            registry.live().await.expect("live").is_empty(),
            "the expired row is invisible"
        );
        assert_eq!(registry.prune().await.expect("prune"), 1);

        // Deregister removes a clean shutdown's row; a TTL is milliseconds.
        registry.register().await.expect("register");
        assert_eq!(registry.deregister().await.expect("deregister"), 1);
        assert!(
            registry.live().await.expect("live").is_empty(),
            "the expired row is invisible"
        );
        assert_eq!(
            InstanceRegistry::new(
                db,
                InstanceIdentity {
                    id: "pod-b".to_owned(),
                    pod_name: None,
                    version: "0.4.1".to_owned(),
                },
            )
            .with_ttl(Duration::from_millis(1))
            .ttl_ms,
            1
        );
    }

    /// The capabilities are written once by `register` and a heartbeat keeps
    /// them: they are what placement reads, and they never change mid-run.
    #[tokio::test]
    async fn capabilities_are_recorded_once_and_survive_heartbeats() {
        let db = migrated().await;
        let registry = InstanceRegistry::new(
            db,
            InstanceIdentity {
                id: "pod-a".to_owned(),
                pod_name: None,
                version: "0.4.1".to_owned(),
            },
        )
        .with_capabilities(r#"{"encoders":["h264_qsv","hevc_qsv"],"hwaccels":["qsv"],"max_jobs":3,"max_hw_jobs":1}"#.to_owned(), 3, 1);
        registry.register().await.expect("register");
        registry.set_role(InstanceRole::Serving);
        registry.heartbeat().await.expect("heartbeat");

        let live = registry.live().await.expect("live");
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].max_jobs, 3);
        assert_eq!(live[0].max_hw_jobs, 1);
        assert!(
            live[0].capabilities.contains("hevc_qsv"),
            "the probe's set is the row's: {}",
            live[0].capabilities
        );
    }

    #[tokio::test]
    async fn a_heartbeat_loop_runs_until_shutdown() {
        let db = migrated().await;
        let registry = InstanceRegistry::new(
            db,
            InstanceIdentity {
                id: "pod-a".to_owned(),
                pod_name: None,
                version: "0.4.1".to_owned(),
            },
        );
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            registry
                .run_heartbeat(Duration::from_millis(5), async move {
                    let _ = stopped.await;
                })
                .await
        });
        stop.send(()).expect("stop");
        task.await.expect("task").expect("run");
    }
}
