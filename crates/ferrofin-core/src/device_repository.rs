//! [`DeviceRepository`] — the raw SQL behind the device manager.
//!
//! The device listing is a fan-out: one row per registered device, each needing
//! its `DeviceOptions` row and its owning user's name. Asking per device is an
//! N+1 (`GET /Devices` ran up to five statements per device), so the lookups
//! live here as **batched** `WHERE … IN (…)` reads keyed by the same values the
//! per-row queries bound. `Guid`/`DeviceId` columns carry SQLite's BINARY
//! collation (the schema declares no `COLLATE`), so keying the returned maps by
//! the exact stored string reproduces the per-row `= ?1` match byte for byte.
//!
//! No trait: a single in-crate impl with no dependency-injection seam, used
//! only by the device manager.

use std::collections::HashMap;

use ferrofin_db::Database;
use ferrofin_db::backend::DbDialect;
use ferrofin_db::dialect::Sql;
use ferrofin_db::entities::security::{DeviceEntity, DeviceOptionsEntity};
use ferrofin_db::executor::DbRow;
use ferrofin_db::store::datetime_from_db;
use ferrofin_db::transfer::Value;

use ferrofin_traits::error::ServiceError;

/// Raw-SQL data access for devices, their options, and their owners' names.
#[derive(Clone)]
pub(crate) struct DeviceRepository {
    db: Database,
}

impl DeviceRepository {
    /// Creates the repository over the database handle.
    pub(crate) fn new(db: Database) -> Self {
        Self { db }
    }

    /// Every device row, most recently active first (C# `GetDevices` ordering),
    /// with an ordinal `DeviceId` tiebreak; the device manager's
    /// `sort_by_activity` then breaks ties in the current culture, as C# does.
    pub(crate) async fn all_by_last_activity(&self) -> Result<Vec<DeviceEntity>, ServiceError> {
        let mut connection = self
            .db
            .acquire()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        connection
            .fetch_all(&Sql::new(
                r#"SELECT * FROM "Devices" ORDER BY "DateLastActivity" DESC, "DeviceId""#,
            ))
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?
            .iter()
            .map(device_row)
            .collect()
    }

    /// The device rows of `user_id` (the stored, uppercase `Guid` form) and
    /// `device_id`, each filter skipped when `None`, in `Id` order (C#
    /// `GetDevices`). Both columns are BINARY, so `=` is the exact match C#
    /// makes on the `Guid` and the ordinal device id, and the login's lookup
    /// seeks `IX_Devices_UserId_DeviceId` instead of reading every device.
    pub(crate) async fn matching(
        &self,
        user_id: Option<&str>,
        device_id: Option<&str>,
    ) -> Result<Vec<DeviceEntity>, ServiceError> {
        let mut connection = self
            .db
            .acquire()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        connection
            .fetch_all(&matching_statement(
                user_id,
                device_id,
                connection.dialect(),
            ))
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?
            .iter()
            .map(device_row)
            .collect()
    }

    /// The `DeviceOptions` rows for `device_ids`, keyed by `DeviceId`.
    ///
    /// Batched replacement for a per-device
    /// `SELECT * FROM "DeviceOptions" WHERE "DeviceId" = ?1 LIMIT 1`: an id
    /// with no row is simply absent from the map, exactly as that query
    /// returned `None`.
    pub(crate) async fn options_for(
        &self,
        device_ids: &[&str],
    ) -> Result<HashMap<String, DeviceOptionsEntity>, ServiceError> {
        let mut out: HashMap<String, DeviceOptionsEntity> = HashMap::new();
        let mut connection = self
            .db
            .acquire()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        for chunk in ferrofin_db::padded_in_chunks(device_ids) {
            let mut text = String::from(r#"SELECT * FROM "DeviceOptions" WHERE "DeviceId" IN ("#);
            push_placeholders(&mut text, chunk.len());
            text.push(')');
            let mut sql = Sql::new(text);
            for id in chunk {
                sql.bind(Value::Text((*id).to_owned()));
            }
            for row in connection
                .fetch_all(&sql)
                .await
                .map_err(|e| ServiceError::Backend(e.to_string()))?
                .iter()
                .map(device_options_row)
                .collect::<Result<Vec<_>, _>>()?
            {
                out.entry(row.device_id.clone()).or_insert(row);
            }
        }
        Ok(out)
    }

    /// The `Username` of each user in `user_ids`, keyed by the stored `Id`.
    ///
    /// Batched replacement for a per-device
    /// `SELECT "Username" FROM "Users" WHERE "Id" = ?1 LIMIT 1`. A missing id
    /// is absent from the map, so the caller can still raise the
    /// "User with UserId … not found" error the per-device read raised.
    pub(crate) async fn usernames_for(
        &self,
        user_ids: &[&str],
    ) -> Result<HashMap<String, String>, ServiceError> {
        let mut out: HashMap<String, String> = HashMap::new();
        let mut connection = self
            .db
            .acquire()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        for chunk in ferrofin_db::padded_in_chunks(user_ids) {
            let mut text = String::from(r#"SELECT "Id", "Username" FROM "Users" WHERE "Id" IN ("#);
            push_placeholders(&mut text, chunk.len());
            text.push(')');
            let mut sql = Sql::new(text);
            for id in chunk {
                sql.bind(Value::Text((*id).to_owned()));
            }
            for row in connection
                .fetch_all(&sql)
                .await
                .map_err(|e| ServiceError::Backend(e.to_string()))?
            {
                out.entry(row.text("Id").unwrap_or_default().to_owned())
                    .or_insert_with(|| row.text("Username").unwrap_or_default().to_owned());
            }
        }
        Ok(out)
    }
}

/// The statement behind [`DeviceRepository::matching`].
///
/// The dummy predicate each optional filter hangs off: `1` on SQLite (whose
/// text stays byte-identical), `true` on PostgreSQL, which rejects an integer
/// where a boolean is required. The statement names its dialect so a shared
/// builder reading it branches the same way.
fn matching_statement(user_id: Option<&str>, device_id: Option<&str>, dialect: DbDialect) -> Sql {
    let always_true = match dialect {
        DbDialect::Sqlite => "1",
        DbDialect::Postgres => "true",
    };
    let mut sql =
        Sql::new(format!(r#"SELECT * FROM "Devices" WHERE {always_true}"#)).with_dialect(dialect);
    if let Some(user_id) = user_id {
        sql.push(r#" AND "UserId" = ?"#);
        sql.bind(Value::Text(user_id.to_owned()));
    }
    if let Some(device_id) = device_id {
        sql.push(r#" AND "DeviceId" = ?"#);
        sql.bind(Value::Text(device_id.to_owned()));
    }
    sql.push(r#" ORDER BY "Id""#);
    sql
}

/// One `Devices` row from a neutral row.
pub(crate) fn device_row(row: &DbRow) -> Result<DeviceEntity, ServiceError> {
    let missing = || ServiceError::Backend("a Devices row lost a column".to_owned());
    Ok(DeviceEntity {
        id: row.integer("Id").ok_or_else(missing)?,
        access_token: row.text("AccessToken").ok_or_else(missing)?.to_owned(),
        app_name: row.text("AppName").ok_or_else(missing)?.to_owned(),
        app_version: row.text("AppVersion").ok_or_else(missing)?.to_owned(),
        date_created: datetime_from_db(row.text("DateCreated").ok_or_else(missing)?)
            .ok_or_else(missing)?,
        date_last_activity: datetime_from_db(row.text("DateLastActivity").ok_or_else(missing)?)
            .ok_or_else(missing)?,
        date_modified: datetime_from_db(row.text("DateModified").ok_or_else(missing)?)
            .ok_or_else(missing)?,
        device_id: row.text("DeviceId").ok_or_else(missing)?.to_owned(),
        device_name: row.text("DeviceName").ok_or_else(missing)?.to_owned(),
        is_active: row.integer("IsActive").is_some_and(|value| value != 0),
        user_id: row.text("UserId").ok_or_else(missing)?.to_owned(),
    })
}

/// One `DeviceOptions` row from a neutral row.
pub(crate) fn device_options_row(row: &DbRow) -> Result<DeviceOptionsEntity, ServiceError> {
    let missing = || ServiceError::Backend("a DeviceOptions row lost a column".to_owned());
    Ok(DeviceOptionsEntity {
        id: row.integer("Id").ok_or_else(missing)?,
        custom_name: row.text("CustomName").map(str::to_owned),
        device_id: row.text("DeviceId").ok_or_else(missing)?.to_owned(),
    })
}

/// Appends a `?, ?, …` placeholder list of length `n` to `sql`.
///
/// Anonymous `?` throughout: SQLite forbids mixing numbered and anonymous
/// placeholders in one statement, and the bind order here is positional.
fn push_placeholders(sql: &mut String, n: usize) {
    for i in 0..n {
        if i > 0 {
            sql.push_str(", ");
        }
        sql.push('?');
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrofin_db::backend::DbDialect;

    use crate::latest_tv_repository::explain_sql;
    use crate::test_support::test_db;

    /// Each filter keeps exactly the rows C# `GetDevices` keeps, in `Id` order:
    /// two users sharing a device id are told apart, and no filter lists all.
    #[tokio::test]
    async fn matching_keeps_the_filtered_rows_in_id_order() {
        use ferrofin_traits::devices::DeviceManager as _;
        let db = test_db().await;
        let (a, b) = (uuid::Uuid::from_u128(0xa1), uuid::Uuid::from_u128(0xb1));
        crate::test_support::seed_user(&db, a).await;
        crate::test_support::seed_named_user(&db, b, "b").await;
        let (a, b) = (
            ferrofin_db::store::guid_to_db(a),
            ferrofin_db::store::guid_to_db(b),
        );
        let devices = crate::device_manager::FerrofinDeviceManager::new(db.clone());
        for (token, user, device_id) in [
            ("t1", &a, "shared"),
            ("t2", &b, "shared"),
            ("t3", &a, "own"),
        ] {
            let now = chrono::Utc::now();
            devices
                .create_device(&DeviceEntity {
                    id: 0,
                    access_token: token.into(),
                    app_name: "app".into(),
                    app_version: "1".into(),
                    date_created: now,
                    date_last_activity: now,
                    date_modified: now,
                    device_id: device_id.into(),
                    device_name: "name".into(),
                    is_active: true,
                    user_id: user.clone(),
                })
                .await
                .expect("create");
        }
        let repo = DeviceRepository::new(db);
        for (user_id, device_id, wanted) in [
            (None, None, vec!["t1", "t2", "t3"]),
            (Some(a.as_str()), None, vec!["t1", "t3"]),
            (None, Some("shared"), vec!["t1", "t2"]),
            (Some(b.as_str()), Some("shared"), vec!["t2"]),
            (Some(b.as_str()), Some("own"), vec![]),
        ] {
            let rows = repo.matching(user_id, device_id).await.expect("query");
            let tokens: Vec<&str> = rows.iter().map(|d| d.access_token.as_str()).collect();
            assert_eq!(tokens, wanted, "{user_id:?}/{device_id:?}");
        }
    }

    /// Every filtered device lookup seeks an index; none reads the whole
    /// table (the login, token revocation and the policy re-check run them).
    #[tokio::test]
    async fn filtered_device_lookups_seek_an_index() {
        let db = test_db().await;
        for (user_id, device_id, wanted) in [
            (
                Some("U"),
                Some("D"),
                "IX_Devices_UserId_DeviceId (UserId=? AND DeviceId=?)",
            ),
            (Some("U"), None, "IX_Devices_UserId_DeviceId (UserId=?)"),
            (None, Some("D"), "(DeviceId=?)"),
        ] {
            let statement = matching_statement(user_id, device_id, DbDialect::Sqlite);
            let binds: Vec<&str> = statement
                .binds()
                .iter()
                .filter_map(|bind| match &bind.value {
                    Value::Text(text) => Some(text.as_str()),
                    _ => None,
                })
                .collect();
            let plan = explain_sql(&db, &statement.render(DbDialect::Sqlite), &binds).await;
            assert!(
                plan.starts_with("SEARCH Devices USING INDEX") && plan.contains(wanted),
                "{user_id:?}/{device_id:?}: {plan}"
            );
        }
        // The PostgreSQL spelling swaps the integer dummy for `true` (and the
        // placeholders for `$n`); the SQLite text above is unchanged.
        let statement = matching_statement(Some("U"), Some("D"), DbDialect::Postgres);
        assert_eq!(
            statement.render(DbDialect::Postgres),
            r#"SELECT * FROM "Devices" WHERE true AND "UserId" = $1 AND "DeviceId" = $2 ORDER BY "Id""#
        );
        assert_eq!(
            matching_statement(None, None, DbDialect::Sqlite).text(),
            r#"SELECT * FROM "Devices" WHERE 1 ORDER BY "Id""#
        );
    }
}
