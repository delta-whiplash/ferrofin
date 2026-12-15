//! The C# `User` OOP behavior as free functions over the `ferrofin-db` rows.
//!
//! Jellyfin's `User` entity carries navigation collections (`Permissions`,
//! `Preferences`, `AccessSchedules`) and a pile of extension methods
//! (`HasPermission`, `GetPreference`, `SetPermission`, `SetPreference`,
//! `AddDefaultPermissions`, `IsParentalScheduleAllowed`, …) in
//! `Jellyfin.Data.UserEntityExtensions`. The port keeps `UserEntity` a flat
//! one-to-one table mirror (Wave 3) and moves that behavior here, backed by the
//! sibling `Permissions` / `Preferences` / `AccessSchedules` tables — the same
//! "OOP hierarchy becomes free functions over the row" rule the item `kinds`
//! module applies.
//!
//! Every helper takes a [`sqlx`] executor so callers can run them inside the
//! caller's transaction. `Guid` identity is the hyphenated `UserEntity::id`
//! string, matching the stored `UserId` foreign keys.

use ferrofin_db::Database;
use ferrofin_db::backend::DbDialect;
use ferrofin_db::dialect::Sql;
use ferrofin_db::enums::{PermissionKind, PreferenceKind};
use ferrofin_db::executor::DbExec;
use ferrofin_db::transfer::Value;

use crate::db_error::db_err;
use ferrofin_traits::error::ServiceError;

/// The delimiter list-valued preferences are stored with (C#
/// `UserEntityExtensions.Delimiter`). The values are `Guid`s or tags, neither of
/// which contains a comma.
const PREFERENCE_DELIMITER: char = ',';

/// The default permission seed applied to every newly created user (C#
/// `AddDefaultPermissions`). Ordered exactly as upstream so a migrated database
/// row-for-row matches Jellyfin.
const DEFAULT_PERMISSIONS: &[(PermissionKind, bool)] = &[
    (PermissionKind::IsAdministrator, false),
    (PermissionKind::IsDisabled, false),
    (PermissionKind::IsHidden, true),
    (PermissionKind::EnableAllChannels, true),
    (PermissionKind::EnableAllDevices, true),
    (PermissionKind::EnableAllFolders, true),
    (PermissionKind::EnableContentDeletion, false),
    (PermissionKind::EnableContentDownloading, true),
    (PermissionKind::EnableMediaConversion, true),
    (PermissionKind::EnableMediaPlayback, true),
    (PermissionKind::EnablePlaybackRemuxing, true),
    (PermissionKind::EnablePublicSharing, true),
    (PermissionKind::EnableRemoteAccess, true),
    (PermissionKind::EnableSyncTranscoding, true),
    (PermissionKind::EnableAudioPlaybackTranscoding, true),
    (PermissionKind::EnableLiveTvAccess, true),
    (PermissionKind::EnableLiveTvManagement, false),
    (PermissionKind::EnableSharedDeviceControl, true),
    (PermissionKind::EnableVideoPlaybackTranscoding, true),
    (PermissionKind::ForceRemoteSourceTranscoding, false),
    (PermissionKind::EnableRemoteControlOfOtherUsers, false),
    (PermissionKind::EnableCollectionManagement, false),
    (PermissionKind::EnableSubtitleManagement, false),
    (PermissionKind::EnableLyricManagement, false),
];

/// Every [`PreferenceKind`] variant, seeded empty on user creation (C#
/// `AddDefaultPreferences` iterates `Enum.GetValues<PreferenceKind>()`).
const ALL_PREFERENCE_KINDS: &[PreferenceKind] = &[
    PreferenceKind::BlockedTags,
    PreferenceKind::BlockedChannels,
    PreferenceKind::BlockedMediaFolders,
    PreferenceKind::EnabledDevices,
    PreferenceKind::EnabledChannels,
    PreferenceKind::EnabledFolders,
    PreferenceKind::EnableContentDeletionFromFolders,
    PreferenceKind::LatestItemExcludes,
    PreferenceKind::MyMediaExcludes,
    PreferenceKind::GroupedFolders,
    PreferenceKind::BlockUnratedItems,
    PreferenceKind::OrderedViews,
    PreferenceKind::AllowedTags,
];

/// [`has_permission`] from the cross-request policy cache ([`Database::user_policy`]), for a read on
/// a request path. Every committed policy write invalidates the user's entry, so it is as current as
/// the database for anything outside a transaction.
///
/// # Errors
/// Returns [`ServiceError::Db`] if the policy read fails.
pub async fn cached_permission(
    db: &Database,
    user_id: &str,
    kind: PermissionKind,
) -> Result<bool, ServiceError> {
    let policy = db.user_policy(user_id).await.map_err(ServiceError::from)?;
    Ok(policy.permission(i32::from(kind)))
}

/// [`get_preference`] from the cross-request policy cache, as [`cached_permission`] reads.
///
/// # Errors
/// Returns [`ServiceError::Db`] if the policy read fails.
pub async fn cached_preference(
    db: &Database,
    user_id: &str,
    kind: PreferenceKind,
) -> Result<Vec<String>, ServiceError> {
    let policy = db.user_policy(user_id).await.map_err(ServiceError::from)?;
    Ok(match policy.preference(i32::from(kind)) {
        Some(v) if !v.is_empty() => v.split(PREFERENCE_DELIMITER).map(str::to_owned).collect(),
        _ => Vec::new(),
    })
}

/// A `Guid`-list preference (C# `GetPreferenceValues<Guid>`) from the cross-request policy cache,
/// as [`cached_permission`] reads. Values that are not GUIDs are skipped, as `Guid.TryParse`
/// skips them.
///
/// # Errors
/// Returns [`ServiceError::Db`] if the policy read fails.
pub async fn cached_guid_preference(
    db: &Database,
    user_id: &str,
    kind: PreferenceKind,
) -> Result<Vec<uuid::Uuid>, ServiceError> {
    Ok(cached_preference(db, user_id, kind)
        .await?
        .iter()
        .filter_map(|v| ferrofin_util::guid_extensions::parse_dotnet_guid(v))
        .collect())
}

/// Whether Live TV is available to this user — C# `LiveTvManager.IsLiveTvEnabled`.
///
/// `user.HasPermission(EnableLiveTvAccess) && (Services.Count > 1 ||
/// TunerHosts.Length > 0)`. Ferrofin ships one Live TV service (M3U), so the
/// service half is never what enables it: a server with no tuner configured has
/// no Live TV, and Jellyfin then leaves the view out of `GetUserViews`
/// entirely — which is why it is absent both from `/Users/{id}/Views` and from
/// the library scope an unscoped query is confined to.
///
/// Both halves come from the cross-request row cache, as upstream answers
/// them from the user it holds and its in-memory `LiveTvOptions`: one views
/// request asks this up to three times.
///
/// # Errors
/// Returns [`ServiceError::Db`] if either read fails.
pub async fn live_tv_enabled_for(db: &Database, user_id: &str) -> Result<bool, ServiceError> {
    if !cached_permission(db, user_id, PermissionKind::EnableLiveTvAccess).await? {
        return Ok(false);
    }
    db.live_tv_tuner_hosts_exist()
        .await
        .map_err(ServiceError::from)
}

/// Whether the user has the given permission (C# `HasPermission`).
///
/// A missing `Permissions` row means the permission is unset, which reads as
/// `false` — matching `Permissions.FirstOrDefault(...)?.Value ?? false`.
///
/// # Errors
/// Returns [`ServiceError::Db`] if the query fails.
pub async fn has_permission(
    executor: &mut dyn DbExec,
    user_id: &str,
    kind: PermissionKind,
) -> Result<bool, ServiceError> {
    let mut sql =
        Sql::new(r#"SELECT "Value" FROM "Permissions" WHERE "UserId" = ?1 AND "Kind" = ?2"#);
    sql.bind(Value::Text(user_id.to_owned()));
    sql.bind(Value::Integer(i64::from(i32::from(kind))));
    let rows = executor
        .fetch_all(&sql)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    Ok(rows.first().is_some_and(|row| match row.get("Value") {
        Some(Value::Integer(v)) => *v != 0,
        Some(Value::Text(v)) => v == "1" || v.eq_ignore_ascii_case("true"),
        _ => false,
    }))
}

/// Sets a permission to `value`, inserting the row when absent (C#
/// `SetPermission`), then drops the user's cached policy rows
/// ([`Database::invalidate_user_policy`]).
///
/// `Permissions` has no unique index on `(UserId, Kind)`, so this mirrors the
/// C# "find then update-or-insert" as an `UPDATE` followed by a conditional
/// `INSERT` ([`set_permission_tx`] on one neutral writer connection — the pair
/// is idempotent, so it needs no surrounding transaction).
///
/// `RowVersion` follows EF's concurrency token (`JellyfinDbContext.
/// HandleConcurrencyToken`): a new row starts at 0, and the `UPDATE` adds 1
/// only when the value changes, as EF marks a tracked row `Modified` only for a
/// changed property.
///
/// # Errors
/// Returns [`ServiceError::Db`] if either statement fails.
pub async fn set_permission(
    db: &Database,
    user_id: &str,
    kind: PermissionKind,
    value: bool,
) -> Result<(), ServiceError> {
    let mut conn = db.acquire_writer().await.map_err(|e| db_err(e.into()))?;
    let result = set_permission_tx(&mut conn, user_id, kind, value).await;
    // Whatever the second statement did: the first may already have changed the row.
    db.invalidate_user_policy(user_id);
    result
}

/// Reads a list-valued preference, split on the delimiter (C# `GetPreference`).
/// An absent or empty value yields an empty list.
///
/// # Errors
/// Returns [`ServiceError::Db`] if the query fails.
pub async fn get_preference(
    conn: &mut dyn DbExec,
    user_id: &str,
    kind: PreferenceKind,
) -> Result<Vec<String>, ServiceError> {
    let mut sql =
        Sql::new(r#"SELECT "Value" FROM "Preferences" WHERE "UserId" = ?1 AND "Kind" = ?2"#);
    sql.bind(Value::Text(user_id.to_owned()));
    sql.bind(Value::Integer(i64::from(i32::from(kind))));
    let value: Option<String> = conn
        .fetch_all(&sql)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?
        .first()
        .and_then(|row| row.text("Value").map(str::to_owned));
    Ok(match value {
        Some(v) if !v.is_empty() => v.split(PREFERENCE_DELIMITER).map(str::to_owned).collect(),
        _ => Vec::new(),
    })
}

/// Writes a list-valued preference, joining `values` with the delimiter (C#
/// `SetPreference`). Inserts the row when absent, updates it otherwise, then
/// drops the user's cached policy rows ([`Database::invalidate_user_policy`]).
///
/// Only tests call it, `ferrofin-livetv`'s among them, so it is not
/// `#[cfg(test)]`; production writes go through [`set_preference_tx`].
///
/// # Errors
/// Returns [`ServiceError::Db`] if either statement fails.
pub async fn set_preference(
    db: &Database,
    user_id: &str,
    kind: PreferenceKind,
    values: &[String],
) -> Result<(), ServiceError> {
    let mut tx = db.begin().await.map_err(|e| db_err(e.into()))?;
    set_preference_tx(&mut tx, user_id, kind, values).await?;
    tx.commit().await.map_err(|e| db_err(e.into()))?;
    db.invalidate_user_policy(user_id);
    Ok(())
}

/// Whether the user is currently within an access schedule, or has none (C#
/// `IsParentalScheduleAllowed`).
///
/// The schedule stores fractional local hours per day-of-week; a user with no
/// schedules is always allowed. Day-of-week matching uses the
/// [`DynamicDayOfWeek`](ferrofin_model::users::DynamicDayOfWeek) grouping
/// (`Everyday` / `Weekday` / `Weekend`) exactly as upstream.
///
/// # Errors
/// Returns [`ServiceError::Db`] if the query fails.
pub async fn is_parental_schedule_allowed(
    executor: &mut dyn DbExec,
    user_id: &str,
    now: chrono::DateTime<chrono::Local>,
) -> Result<bool, ServiceError> {
    use chrono::{Datelike as _, Timelike as _};

    let mut sql = Sql::new(
        r#"SELECT "DayOfWeek", "StartHour", "EndHour" FROM "AccessSchedules" WHERE "UserId" = ?1"#,
    );
    sql.bind(Value::Text(user_id.to_owned()));
    let rows = executor
        .fetch_all(&sql)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;

    if rows.is_empty() {
        return Ok(true);
    }

    // TimeOfDay.TotalHours includes subsecond time: the first fraction of a
    // second after EndHour must not remain inside the allowed window.
    let hour = (f64::from(now.num_seconds_from_midnight())
        + f64::from(now.nanosecond()) / 1_000_000_000.0)
        / 3600.0;
    let weekday = now.date_naive().weekday();

    Ok(rows.iter().any(|row| {
        let day = i32::try_from(row.integer("DayOfWeek").unwrap_or_default()).unwrap_or_default();
        day_matches(day, weekday)
            && hour >= real_column(row, "StartHour")
            && hour <= real_column(row, "EndHour")
    }))
}

/// A REAL column read from a neutral row: `Real` on both backends, with an
/// integer spellings (a whole hour stored as `10` rather than `10.0`) still
/// reading as that hour.
#[allow(clippy::cast_precision_loss)] // a whole hour is exact in f64
fn real_column(row: &ferrofin_db::executor::DbRow, name: &str) -> f64 {
    match row.get(name) {
        Some(Value::Real(v)) => *v,
        Some(Value::Integer(v)) => *v as f64,
        _ => 0.0,
    }
}

/// Whether a stored [`DynamicDayOfWeek`](ferrofin_model::users::DynamicDayOfWeek)
/// discriminant covers `weekday` (C# `DynamicDayOfWeek.Contains`).
///
/// Discriminants `0..=6` are `Sunday..Saturday`, `7` is `Everyday`, `8` is
/// `Weekday` (Mon–Fri), and `9` is `Weekend` (Sat/Sun).
fn day_matches(day: i32, weekday: chrono::Weekday) -> bool {
    use chrono::Weekday;
    match day {
        7 => true,
        8 => !matches!(weekday, Weekday::Sat | Weekday::Sun),
        9 => matches!(weekday, Weekday::Sat | Weekday::Sun),
        // 0 = Sunday … 6 = Saturday (C# System.DayOfWeek order).
        d @ 0..=6 => {
            let target = [
                Weekday::Sun,
                Weekday::Mon,
                Weekday::Tue,
                Weekday::Wed,
                Weekday::Thu,
                Weekday::Fri,
                Weekday::Sat,
            ][usize::try_from(d).unwrap_or(0)];
            weekday == target
        }
        _ => false,
    }
}

/// Seeds the default permissions and (empty) preferences for a freshly created
/// user (C# `AddDefaultPermissions` + `AddDefaultPreferences`), with each of
/// `granted` set true: `InitializeAsync` sets its grants on the entity before
/// its `Add`, so they are inserted, not updated. Every row starts at
/// `RowVersion` 0, as an added entity does.
///
/// Runs inside the caller's transaction so a half-seeded user is never
/// committed.
///
/// # Errors
/// Returns [`ServiceError::Db`] if any insert fails.
pub async fn seed_defaults(
    tx: &mut dyn DbExec,
    user_id: &str,
    granted: &[PermissionKind],
) -> Result<(), ServiceError> {
    for (kind, value) in DEFAULT_PERMISSIONS {
        let mut sql = Sql::new(
            r#"INSERT INTO "Permissions" ("Kind", "RowVersion", "UserId", "Value")
               VALUES (?1, 0, ?2, ?3)"#,
        );
        sql.bind(Value::Integer(i64::from(i32::from(*kind))));
        sql.bind(Value::Text(user_id.to_owned()));
        sql.bind(Value::Integer(i64::from(*value || granted.contains(kind))));
        tx.execute(&sql)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
    }

    for kind in ALL_PREFERENCE_KINDS {
        let mut sql = Sql::new(
            r#"INSERT INTO "Preferences" ("Kind", "RowVersion", "UserId", "Value")
               VALUES (?1, 0, ?2, '')"#,
        );
        sql.bind(Value::Integer(i64::from(i32::from(*kind))));
        sql.bind(Value::Text(user_id.to_owned()));
        tx.execute(&sql)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
    }

    Ok(())
}

/// Writes a list-valued preference inside a caller-owned transaction: an
/// `UPDATE`, then a conditional `INSERT` for a kind the user's row set lacks (a
/// database adopted from Jellyfin may not carry every kind). `RowVersion` is
/// kept as [`set_permission`] keeps it.
///
/// # Errors
///
/// Returns a backend error when either statement fails.
pub async fn set_preference_tx(
    conn: &mut dyn DbExec,
    user_id: &str,
    kind: PreferenceKind,
    values: &[String],
) -> Result<(), ServiceError> {
    let joined = values.join(&PREFERENCE_DELIMITER.to_string());
    // SQLite'"'"'s null-safe `IS NOT` between values is PostgreSQL'"'"'s IS DISTINCT FROM.
    let update_sql = match conn.dialect() {
        DbDialect::Sqlite => {
            r#"UPDATE "Preferences" SET "Value" = ?3, "RowVersion" = "RowVersion" + 1
               WHERE "UserId" = ?1 AND "Kind" = ?2 AND "Value" IS NOT ?3"#
        }
        DbDialect::Postgres => {
            r#"UPDATE "Preferences" SET "Value" = ?3, "RowVersion" = "RowVersion" + 1
               WHERE "UserId" = ?1 AND "Kind" = ?2 AND "Value" IS DISTINCT FROM ?3"#
        }
    };
    let mut update = Sql::new(update_sql);
    update.bind(Value::Text(user_id.to_owned()));
    update.bind(Value::Integer(i64::from(i32::from(kind))));
    update.bind(Value::Text(joined.clone()));
    conn.execute(&update)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    let mut insert = Sql::new(
        r#"INSERT INTO "Preferences" ("Kind", "RowVersion", "UserId", "Value")
           SELECT ?2, 0, ?1, ?3
           WHERE NOT EXISTS (
               SELECT 1 FROM "Preferences" WHERE "UserId" = ?1 AND "Kind" = ?2
           )"#,
    );
    insert.bind(Value::Text(user_id.to_owned()));
    insert.bind(Value::Integer(i64::from(i32::from(kind))));
    insert.bind(Value::Text(joined));
    conn.execute(&insert)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    Ok(())
}

/// Sets a permission inside the caller's transaction (a policy save, or the
/// creation of a user an outside provider signs in). Runs the same
/// `UPDATE`-then-conditional-`INSERT` as [`set_permission`], `RowVersion`
/// included, against the transaction connection.
///
/// # Errors
/// Returns [`ServiceError::Db`] if either statement fails.
pub async fn set_permission_tx(
    tx: &mut dyn DbExec,
    user_id: &str,
    kind: PermissionKind,
    value: bool,
) -> Result<(), ServiceError> {
    let mut update = Sql::new(match tx.dialect() {
        ferrofin_db::backend::DbDialect::Sqlite => {
            r#"UPDATE "Permissions" SET "Value" = ?3, "RowVersion" = "RowVersion" + 1
               WHERE "UserId" = ?1 AND "Kind" = ?2 AND "Value" IS NOT ?3"#
        }
        // SQLite's null-safe `IS NOT` is PostgreSQL's `IS DISTINCT FROM`.
        ferrofin_db::backend::DbDialect::Postgres => {
            r#"UPDATE "Permissions" SET "Value" = ?3, "RowVersion" = "RowVersion" + 1
               WHERE "UserId" = ?1 AND "Kind" = ?2 AND "Value" IS DISTINCT FROM ?3"#
        }
    });
    update.bind(Value::Text(user_id.to_owned()));
    update.bind(Value::Integer(i64::from(i32::from(kind))));
    update.bind(Value::Integer(i64::from(value)));
    tx.execute(&update)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;

    let mut insert = Sql::new(
        r#"INSERT INTO "Permissions" ("Kind", "RowVersion", "UserId", "Value")
           SELECT ?2, 0, ?1, ?3
           WHERE NOT EXISTS (
               SELECT 1 FROM "Permissions" WHERE "UserId" = ?1 AND "Kind" = ?2
           )"#,
    );
    insert.bind(Value::Text(user_id.to_owned()));
    insert.bind(Value::Integer(i64::from(i32::from(kind))));
    insert.bind(Value::Integer(i64::from(value)));
    tx.execute(&insert)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{seed_user, test_db};
    use ferrofin_db::store::guid_to_db;
    use uuid::Uuid;

    #[tokio::test]
    async fn default_permissions_read_back() {
        let db = test_db().await;
        let id = Uuid::from_u128(1);
        seed_user(&db, id).await;
        let mut tx = db.writer().begin().await.expect("begin");
        seed_defaults(&mut tx, &guid_to_db(id), &[])
            .await
            .expect("seed");
        tx.commit().await.expect("commit");

        let mut conn = db.acquire().await.expect("acquire");
        assert!(
            has_permission(&mut conn, &guid_to_db(id), PermissionKind::EnableAllDevices)
                .await
                .expect("has perm")
        );
        assert!(
            !has_permission(&mut conn, &guid_to_db(id), PermissionKind::IsAdministrator)
                .await
                .expect("has perm")
        );
    }

    #[tokio::test]
    async fn set_permission_inserts_then_updates() {
        let db = test_db().await;
        let id = Uuid::from_u128(2);
        seed_user(&db, id).await;

        set_permission(&db, &guid_to_db(id), PermissionKind::IsAdministrator, true)
            .await
            .expect("insert");
        let mut conn = db.acquire().await.expect("acquire");
        assert!(
            has_permission(&mut conn, &guid_to_db(id), PermissionKind::IsAdministrator)
                .await
                .expect("read")
        );

        drop(conn);
        set_permission(&db, &guid_to_db(id), PermissionKind::IsAdministrator, false)
            .await
            .expect("update");
        let mut conn = db.acquire().await.expect("acquire");
        assert!(
            !has_permission(&mut conn, &guid_to_db(id), PermissionKind::IsAdministrator)
                .await
                .expect("read")
        );
    }

    #[tokio::test]
    async fn missing_permission_is_false() {
        let db = test_db().await;
        let id = Uuid::from_u128(3);
        seed_user(&db, id).await;
        let mut conn = db.acquire().await.expect("acquire");
        assert!(
            !has_permission(&mut conn, &guid_to_db(id), PermissionKind::EnableAllDevices)
                .await
                .expect("read")
        );
    }

    #[rstest::rstest]
    #[case(9, 29, 59, 999_999_900, false)]
    #[case(9, 30, 0, 0, true)]
    #[case(10, 30, 0, 0, true)]
    #[case(10, 30, 0, 100, false)]
    #[case(10, 30, 0, 500_000_000, false)]
    #[tokio::test]
    async fn stored_schedule_preserves_fractional_second_boundaries(
        #[case] hour: u32,
        #[case] minute: u32,
        #[case] second: u32,
        #[case] nanos: u32,
        #[case] expected: bool,
    ) {
        use chrono::TimeZone as _;
        let db = test_db().await;
        let id = Uuid::new_v4();
        seed_user(&db, id).await;
        let schedule = ferrofin_model::users::AccessSchedule {
            day_of_week: ferrofin_model::users::DynamicDayOfWeek::Everyday,
            start_hour: 9.5,
            end_hour: 10.5,
            ..Default::default()
        };
        crate::access_schedule_repository::replace(db.writer(), &guid_to_db(id), &[schedule])
            .await
            .unwrap();
        let local = chrono::NaiveDate::from_ymd_opt(2026, 10, 5)
            .unwrap()
            .and_hms_nano_opt(hour, minute, second, nanos)
            .unwrap();
        let now = chrono::Local.from_local_datetime(&local).single().unwrap();
        let mut conn = db.acquire().await.expect("acquire");
        assert_eq!(
            is_parental_schedule_allowed(&mut conn, &guid_to_db(id), now)
                .await
                .unwrap(),
            expected
        );
    }

    #[tokio::test]
    async fn no_schedules_is_always_allowed() {
        let db = test_db().await;
        let id = Uuid::from_u128(4);
        seed_user(&db, id).await;
        let mut conn = db.acquire().await.expect("acquire");
        assert!(
            is_parental_schedule_allowed(&mut conn, &guid_to_db(id), chrono::Local::now())
                .await
                .expect("allowed")
        );
    }

    /// Live TV is a permission AND a tuner: neither half alone turns it on.
    /// A `EnableLiveTvAccess`-holding user on a tuner-less server has no Live
    /// TV — which is what keeps an adopted server's view list at Jellyfin's 8
    /// rather than 9.
    #[tokio::test]
    async fn live_tv_needs_both_the_permission_and_a_tuner() {
        let db = test_db().await;
        let id = Uuid::from_u128(77);
        seed_user(&db, id).await;
        let user = guid_to_db(id);
        let mut tx = db.writer().begin().await.expect("begin");
        seed_defaults(&mut tx, &user, &[]).await.expect("seed");
        tx.commit().await.expect("commit");

        // Permission granted, no tuner configured.
        let mut conn = db.acquire().await.expect("acquire");
        assert!(
            has_permission(&mut conn, &user, PermissionKind::EnableLiveTvAccess)
                .await
                .expect("has perm")
        );
        drop(conn);
        assert!(!live_tv_enabled_for(&db, &user).await.expect("gate"));

        db.upsert_live_tv_tuner_host("t1", "http://tuner", "m3u", "{}")
            .await
            .expect("tuner");
        assert!(live_tv_enabled_for(&db, &user).await.expect("gate"));

        // …and a tuner does not override a revoked permission.
        set_permission(&db, &user, PermissionKind::EnableLiveTvAccess, false)
            .await
            .expect("revoke");
        assert!(!live_tv_enabled_for(&db, &user).await.expect("gate"));
    }

    /// What one backend observed, to compare SQLite against PostgreSQL.
    #[allow(clippy::struct_excessive_bools)] // one field per observed permission
    #[derive(Debug, PartialEq, Eq)]
    struct PolicyObservations {
        admin_seeded: bool,
        devices_seeded: bool,
        admin_after_set: bool,
        admin_after_revoke: bool,
        missing_is_false: bool,
        folder_preference: Vec<String>,
        schedule: Vec<bool>,
        unscheduled_allowed: bool,
    }

    /// Inserts one `Users` row through the neutral executor (the
    /// `test_support::seed_user` fixture is SQLite-pool-only).
    async fn seed_user_neutral(db: &Database, id: Uuid, username: &str) {
        let mut conn = db.acquire().await.expect("acquire");
        let mut sql = Sql::new(
            r#"INSERT INTO "Users"
               ("Id", "AuthenticationProviderId", "DisplayCollectionsView",
                "DisplayMissingEpisodes", "EnableAutoLogin", "EnableLocalPassword",
                "EnableNextEpisodeAutoPlay", "EnableUserPreferenceAccess",
                "HidePlayedInLatest", "InternalId", "InvalidLoginAttemptCount",
                "MaxActiveSessions", "MustUpdatePassword",
                "PasswordResetProviderId", "PlayDefaultAudioTrack",
                "RememberAudioSelections", "RememberSubtitleSelections",
                "RowVersion", "SubtitleMode", "SyncPlayAccess", "Username", "NormalizedUsername")
               VALUES (?1, '', 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, '', 1, 1, 1, 0, 0, 0, ?2, ?3)"#,
        );
        sql.bind(Value::Text(guid_to_db(id)));
        sql.bind(Value::Text(username.to_owned()));
        sql.bind(Value::Text(
            ferrofin_util::string_extensions::upper_invariant(username),
        ));
        conn.execute(&sql).await.expect("insert user");
    }

    /// `has_permission` on a fresh neutral connection, released before any
    /// other `Database` call (the in-memory pool has one connection).
    async fn permission_of(db: &Database, user: &str, kind: PermissionKind) -> bool {
        let mut conn = db.acquire().await.expect("acquire");
        has_permission(&mut conn, user, kind)
            .await
            .expect("has permission")
    }

    /// The exercise both backends run: seeded defaults, a set then a revoke,
    /// a missing row, a list preference round trip, and an `Everyday`
    /// 09:30–10:30 schedule probed across both fractional-second boundaries.
    async fn exercise_policy(db: &Database) -> PolicyObservations {
        use chrono::TimeZone as _;
        let id = Uuid::from_u128(0x11CE_1001);
        let bare = Uuid::from_u128(0x11CE_1002);
        seed_user_neutral(db, id, "policy").await;
        seed_user_neutral(db, bare, "bare").await;
        let user = guid_to_db(id);

        let mut tx = db.begin().await.expect("begin");
        seed_defaults(&mut tx, &user, &[])
            .await
            .expect("seed defaults");
        tx.commit().await.expect("commit");

        let admin_seeded = permission_of(db, &user, PermissionKind::IsAdministrator).await;
        let devices_seeded = permission_of(db, &user, PermissionKind::EnableAllDevices).await;

        set_permission(db, &user, PermissionKind::IsAdministrator, true)
            .await
            .expect("grant");
        let admin_after_set = permission_of(db, &user, PermissionKind::IsAdministrator).await;

        set_permission(db, &user, PermissionKind::IsAdministrator, false)
            .await
            .expect("revoke");
        let admin_after_revoke = permission_of(db, &user, PermissionKind::IsAdministrator).await;

        let missing_is_false =
            permission_of(db, &guid_to_db(bare), PermissionKind::EnableAllFolders).await;

        set_preference(
            db,
            &user,
            PreferenceKind::EnabledFolders,
            &["folder-a".to_owned(), "folder-b".to_owned()],
        )
        .await
        .expect("set preference");
        let folder_preference = {
            let mut conn = db.acquire().await.expect("acquire");
            get_preference(&mut conn, &user, PreferenceKind::EnabledFolders)
                .await
                .expect("get preference")
        };

        {
            let mut conn = db.acquire().await.expect("acquire");
            let mut sql = Sql::new(
                r#"INSERT INTO "AccessSchedules" ("DayOfWeek", "StartHour", "EndHour", "UserId")
                   VALUES (?1, ?2, ?3, ?4)"#,
            );
            sql.bind(Value::Integer(7));
            sql.bind(Value::Real(9.5));
            sql.bind(Value::Real(10.5));
            sql.bind(Value::Text(user.clone()));
            conn.execute(&sql).await.expect("insert schedule");
        }
        let mut schedule = Vec::new();
        for (hour, minute, second, nanos) in [
            (9, 29, 59, 999_999_900),
            (9, 30, 0, 0),
            (10, 30, 0, 0),
            (10, 30, 0, 100),
        ] {
            let local = chrono::NaiveDate::from_ymd_opt(2026, 10, 5)
                .unwrap()
                .and_hms_nano_opt(hour, minute, second, nanos)
                .unwrap();
            let now = chrono::Local.from_local_datetime(&local).single().unwrap();
            let mut conn = db.acquire().await.expect("acquire");
            schedule.push(
                is_parental_schedule_allowed(&mut conn, &user, now)
                    .await
                    .expect("schedule"),
            );
        }
        let unscheduled_allowed = {
            let mut conn = db.acquire().await.expect("acquire");
            is_parental_schedule_allowed(&mut conn, &guid_to_db(bare), chrono::Local::now())
                .await
                .expect("unscheduled")
        };

        PolicyObservations {
            admin_seeded,
            devices_seeded,
            admin_after_set,
            admin_after_revoke,
            missing_is_false,
            folder_preference,
            schedule,
            unscheduled_allowed,
        }
    }

    /// The user_entity_ext round trip runs identically on SQLite and
    /// PostgreSQL.
    #[tokio::test]
    async fn user_entity_ext_runs_on_both_backends() {
        use ferrofin_db::executor::DbExec as _;
        use sqlx::Connection as _;
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT_SCHEMA: AtomicU64 = AtomicU64::new(0);

        let sqlite = test_db().await;
        let expected = exercise_policy(&sqlite).await;
        assert!(!expected.admin_seeded, "administrators are not seeded");
        assert!(expected.devices_seeded, "device access is seeded on");
        assert!(expected.admin_after_set, "a granted permission reads back");
        assert!(
            !expected.admin_after_revoke,
            "a revoked permission reads back"
        );
        assert!(!expected.missing_is_false, "a missing row reads as false");
        assert_eq!(
            expected.folder_preference,
            ["folder-a".to_owned(), "folder-b".to_owned()]
        );
        assert_eq!(
            expected.schedule,
            [false, true, true, false],
            "09:29:59.999… is before the window, 09:30 and 10:30:00.000 are \
             inside it, and the first fraction after 10:30 is outside"
        );
        assert!(expected.unscheduled_allowed, "no schedules means allowed");

        let Ok(url) = std::env::var("FERROFIN_TEST_DATABASE_URL") else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
            return;
        };
        let schema = format!(
            "userentity_{}_{}",
            std::process::id(),
            NEXT_SCHEMA.fetch_add(1, Ordering::Relaxed)
        );
        let mut admin = sqlx::PgConnection::connect(&url)
            .await
            .expect("admin connection");
        for statement in [
            format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"),
            format!("CREATE SCHEMA \"{schema}\""),
        ] {
            admin
                .execute(&Sql::new(statement))
                .await
                .expect("admin statement");
        }
        let pg_db = Database::connect_postgres_in_schema(&url, &schema)
            .await
            .expect("postgres database");
        let model_db = Database::connect_in_memory().await.expect("sqlite model");
        model_db.run_migrations().await.expect("migrate model");
        let model = ferrofin_db::pg_schema::read_sqlite(model_db.pool())
            .await
            .expect("read schema");
        {
            let mut connection = pg_db.acquire().await.expect("acquire");
            for statement in ferrofin_db::pg_schema::translate(&model) {
                connection
                    .execute(&Sql::new(statement))
                    .await
                    .expect("apply schema");
            }
        }
        let actual = exercise_policy(&pg_db).await;
        drop(pg_db);
        admin
            .execute(&Sql::new(format!("DROP SCHEMA \"{schema}\" CASCADE")))
            .await
            .ok();
        assert_eq!(expected, actual, "the policy round trip agrees");
    }
}
