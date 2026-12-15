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
use sqlx::SqliteExecutor;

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
/// `INSERT` (each on its own pooled connection — the pair is idempotent, so it
/// needs no surrounding transaction).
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
    let pool = db.writer();
    sqlx::query(
        r#"UPDATE "Permissions" SET "Value" = ?3, "RowVersion" = "RowVersion" + 1
           WHERE "UserId" = ?1 AND "Kind" = ?2 AND "Value" IS NOT ?3"#,
    )
    .bind(user_id)
    .bind(i32::from(kind))
    .bind(value)
    .execute(pool)
    .await
    .map_err(db_err)?;

    let inserted = sqlx::query(
        r#"INSERT INTO "Permissions" ("Kind", "RowVersion", "UserId", "Value")
           SELECT ?2, 0, ?1, ?3
           WHERE NOT EXISTS (
               SELECT 1 FROM "Permissions" WHERE "UserId" = ?1 AND "Kind" = ?2
           )"#,
    )
    .bind(user_id)
    .bind(i32::from(kind))
    .bind(value)
    .execute(pool)
    .await
    .map_err(db_err);
    // Whatever the second statement did: the first may already have changed the row.
    db.invalidate_user_policy(user_id);
    inserted.map(drop)
}

/// Reads a list-valued preference, split on the delimiter (C# `GetPreference`).
/// An absent or empty value yields an empty list.
///
/// # Errors
/// Returns [`ServiceError::Db`] if the query fails.
pub async fn get_preference<'e, E>(
    executor: E,
    user_id: &str,
    kind: PreferenceKind,
) -> Result<Vec<String>, ServiceError>
where
    E: SqliteExecutor<'e>,
{
    let value: Option<String> = sqlx::query_scalar(
        r#"SELECT "Value" FROM "Preferences" WHERE "UserId" = ?1 AND "Kind" = ?2"#,
    )
    .bind(user_id)
    .bind(i32::from(kind))
    .fetch_optional(executor)
    .await
    .map_err(db_err)?;
    Ok(match value {
        Some(v) if !v.is_empty() => v.split(PREFERENCE_DELIMITER).map(str::to_owned).collect(),
        _ => Vec::new(),
    })
}

/// [`get_preference`] on a neutral connection.
///
/// # Errors
/// Returns [`ServiceError::Db`] if the query fails.
pub async fn get_preference_in(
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
    let mut tx = db.writer().begin().await.map_err(db_err)?;
    set_preference_tx(&mut tx, user_id, kind, values).await?;
    tx.commit().await.map_err(db_err)?;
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
}
