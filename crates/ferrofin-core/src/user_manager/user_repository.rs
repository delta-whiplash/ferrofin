//! Persistence operations for accounts: authentication and the profile image.

use ferrofin_db::Database;
use ferrofin_db::dialect::Sql;
use ferrofin_db::entities::users::ImageInfoEntity;
use ferrofin_db::enums::PermissionKind;
use ferrofin_db::executor::DbExec;
use ferrofin_db::store::{datetime_from_db, datetime_to_db};
use ferrofin_db::transfer::Value;
use ferrofin_traits::error::ServiceError;
#[cfg(test)]
use sqlx::SqlitePool;

/// The count of users who are not disabled, from any executor (C#
/// `GetUsers().Count(i => !i.HasPermission(PermissionKind.IsDisabled))`, the
/// policy guard's). A user with no `IsDisabled` row counts as enabled, as
/// `has_permission` reads a missing row as `false`.
pub(super) async fn enabled_count(conn: &mut dyn DbExec) -> Result<i64, ServiceError> {
    let mut sql = Sql::new(
        r#"SELECT COUNT(*) AS "Count" FROM "Users" u
           WHERE NOT EXISTS (
               SELECT 1 FROM "Permissions" p
               WHERE p."UserId" = u."Id" AND p."Kind" = ?1 AND p."Value" = 1
           )"#,
    );
    sql.bind(Value::Integer(i64::from(i32::from(
        PermissionKind::IsDisabled,
    ))));
    let rows = conn
        .fetch_all(&sql)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    Ok(rows
        .first()
        .and_then(|row| row.integer("Count"))
        .unwrap_or(0))
}

/// Changes only the selected provider, preserving concurrent preference edits.
pub(super) async fn set_authentication_provider(
    conn: &mut dyn DbExec,
    user_id: &str,
    provider_id: &str,
) -> Result<(), ServiceError> {
    let mut sql = Sql::new(r#"UPDATE "Users" SET "AuthenticationProviderId" = ?2 WHERE "Id" = ?1"#);
    sql.bind(Value::Text(user_id.to_owned()));
    sql.bind(Value::Text(provider_id.to_owned()));
    conn.execute(&sql)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    Ok(())
}

/// Sets the providers a user signs in and resets their password through, on
/// any executor (the insert's transaction, for a user an outside provider
/// creates).
pub(super) async fn set_providers(
    conn: &mut dyn ferrofin_db::executor::DbExec,
    user_id: &str,
    authentication_provider_id: &str,
    password_reset_provider_id: &str,
) -> Result<(), ferrofin_traits::error::ServiceError> {
    let mut sql = Sql::new(
        r#"UPDATE "Users" SET "AuthenticationProviderId" = ?2, "PasswordResetProviderId" = ?3
           WHERE "Id" = ?1"#,
    );
    sql.bind(Value::Text(user_id.to_owned()));
    sql.bind(Value::Text(authentication_provider_id.to_owned()));
    sql.bind(Value::Text(password_reset_provider_id.to_owned()));
    conn.execute(&sql)
        .await
        .map_err(|e| ferrofin_traits::error::ServiceError::Backend(e.to_string()))?;
    Ok(())
}

/// Locks a user out at the failed-login limit, as upstream's `AuthenticateUser`
/// does (`UserManager.cs:680-687`): sets `IsDisabled`, adding the row at 0 when
/// the user has none, and adds 1 to the `RowVersion` of the user and of every
/// one of its `Permissions` and `Preferences` rows. Upstream's user is the
/// untracked graph `UserQuery` loaded, so `dbContext.Update(user)` marks all of
/// it `Modified` before the one `SaveChangesAsync`.
pub(super) async fn lock_out(db: &Database, user_id: &str) -> Result<(), ServiceError> {
    let disabled = i64::from(i32::from(PermissionKind::IsDisabled));
    let mut tx = db
        .begin_write()
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    let mut update = Sql::new(
        r#"UPDATE "Permissions" SET "RowVersion" = "RowVersion" + 1,
               "Value" = CASE WHEN "Kind" = ?2 THEN 1 ELSE "Value" END
           WHERE "UserId" = ?1"#,
    );
    update.bind(Value::Text(user_id.to_owned()));
    update.bind(Value::Integer(disabled));
    tx.execute(&update)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    let mut insert = Sql::new(
        r#"INSERT INTO "Permissions" ("Kind", "RowVersion", "UserId", "Value")
           SELECT ?2, 0, ?1, 1
           WHERE NOT EXISTS (
               SELECT 1 FROM "Permissions" WHERE "UserId" = ?1 AND "Kind" = ?2
           )"#,
    );
    insert.bind(Value::Text(user_id.to_owned()));
    insert.bind(Value::Integer(disabled));
    tx.execute(&insert)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    for statement in [
        r#"UPDATE "Preferences" SET "RowVersion" = "RowVersion" + 1 WHERE "UserId" = ?1"#,
        r#"UPDATE "Users" SET "RowVersion" = "RowVersion" + 1 WHERE "Id" = ?1"#,
    ] {
        let mut sql = Sql::new(statement);
        sql.bind(Value::Text(user_id.to_owned()));
        tx.execute(&sql)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
    }
    tx.commit()
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))
}

/// Stores a user's password hash (`None` for a password-less user), bumping
/// `RowVersion` as an EF save of the entity does.
pub(super) async fn set_password(
    conn: &mut dyn ferrofin_db::executor::DbExec,
    user_id: &str,
    hash: Option<&str>,
) -> Result<(), ferrofin_traits::error::ServiceError> {
    let mut sql = Sql::new(
        r#"UPDATE "Users" SET "Password" = ?2, "RowVersion" = "RowVersion" + 1
           WHERE "Id" = ?1"#,
    );
    sql.bind(Value::Text(user_id.to_owned()));
    match hash {
        Some(hash) => {
            sql.bind(Value::Text(hash.to_owned()));
        }
        None => {
            sql.bind_typed(Value::Null, "text");
        }
    }
    conn.execute(&sql)
        .await
        .map_err(|e| ferrofin_traits::error::ServiceError::Backend(e.to_string()))?;
    Ok(())
}

/// Makes every later write of a password fail, for the test of what such a
/// failure leaves behind.
#[cfg(test)]
pub(super) async fn refuse_password_writes(pool: &SqlitePool) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"CREATE TRIGGER "refuse_passwords" BEFORE UPDATE OF "Password" ON "Users"
           BEGIN SELECT RAISE(ABORT, 'no password today'); END"#,
    )
    .execute(pool)
    .await?;
    Ok(())
}

/// A user's `ImageInfos` row, or `None` when they have no profile image.
pub(super) async fn profile_image(
    conn: &mut dyn DbExec,
    user_id: &str,
) -> Result<Option<ImageInfoEntity>, ServiceError> {
    let mut sql = Sql::new(r#"SELECT * FROM "ImageInfos" WHERE "UserId" = ?1 LIMIT 1"#);
    sql.bind(Value::Text(user_id.to_owned()));
    let rows = conn
        .fetch_all(&sql)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    Ok(rows.first().map(|row| ImageInfoEntity {
        id: row.integer("Id").unwrap_or_default(),
        last_modified: row
            .text("LastModified")
            .and_then(datetime_from_db)
            .unwrap_or_default(),
        path: row.text("Path").unwrap_or_default().to_owned(),
        user_id: row.text("UserId").map(str::to_owned),
    }))
}

/// Replaces a user's `ImageInfos` row with one for `path` (one image per user:
/// `UserId` is unique).
pub(super) async fn replace_profile_image(
    conn: &mut dyn DbExec,
    user_id: &str,
    path: &str,
) -> Result<(), ServiceError> {
    delete_profile_image(conn, user_id).await?;
    let mut insert = Sql::new(
        r#"INSERT INTO "ImageInfos" ("LastModified", "Path", "UserId") VALUES (?1, ?2, ?3)"#,
    );
    insert.bind(Value::Text(datetime_to_db(chrono::Utc::now())));
    insert.bind(Value::Text(path.to_owned()));
    insert.bind(Value::Text(user_id.to_owned()));
    conn.execute(&insert)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    Ok(())
}

/// Deletes a user's `ImageInfos` row, returning the path it held.
pub(super) async fn delete_profile_image(
    conn: &mut dyn DbExec,
    user_id: &str,
) -> Result<Option<String>, ServiceError> {
    let mut sql = Sql::new(r#"DELETE FROM "ImageInfos" WHERE "UserId" = ?1 RETURNING "Path""#);
    sql.bind(Value::Text(user_id.to_owned()));
    let rows = conn
        .fetch_all(&sql)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    Ok(rows
        .first()
        .and_then(|row| row.text("Path"))
        .map(str::to_owned))
}

/// Points a user's `ImageInfos` row at `path`.
pub(super) async fn set_profile_image_path(
    conn: &mut dyn DbExec,
    user_id: &str,
    path: &str,
) -> Result<(), ServiceError> {
    let mut sql = Sql::new(r#"UPDATE "ImageInfos" SET "Path" = ?2 WHERE "UserId" = ?1"#);
    sql.bind(Value::Text(user_id.to_owned()));
    sql.bind(Value::Text(path.to_owned()));
    conn.execute(&sql)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    Ok(())
}

/// Test-only: the `RowVersion` of a user's `Users` row, and the `(Kind, RowVersion)` of each of
/// its `Permissions` and `Preferences` rows, in `Kind` order.
#[cfg(test)]
pub(super) async fn row_versions(
    pool: &SqlitePool,
    user_id: &str,
) -> Result<(i64, Vec<(i32, i64)>, Vec<(i32, i64)>), sqlx::Error> {
    let user = sqlx::query_scalar(r#"SELECT "RowVersion" FROM "Users" WHERE "Id" = ?1"#)
        .bind(user_id)
        .fetch_one(pool)
        .await?;
    let permissions = sqlx::query_as(
        r#"SELECT "Kind", "RowVersion" FROM "Permissions" WHERE "UserId" = ?1 ORDER BY "Kind""#,
    )
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    let preferences = sqlx::query_as(
        r#"SELECT "Kind", "RowVersion" FROM "Preferences" WHERE "UserId" = ?1 ORDER BY "Kind""#,
    )
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    Ok((user, permissions, preferences))
}
