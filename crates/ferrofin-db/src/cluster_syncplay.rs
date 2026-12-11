//! The HA SyncPlay tables' SQL: groups, their member sessions, and the
//! `syncplay` bus broadcasts.
//!
//! The tables are created by migration `0058_cluster_syncplay_quickconnect.sql`;
//! the runtime that drives them lives in `ferrofin-core`'s SyncPlay manager
//! (`docs/investigations/postgres-ha-state-design.md`, section 4.5). Everything
//! here runs through the neutral executor ([`DbExec`]) so the same statements
//! run on SQLite and PostgreSQL, and every time value is the database clock
//! ([`now_ms`]), never a process clock.
//!
//! On SQLite the tables exist and the functions work, but the server keeps its
//! single-process registry ([`DatabaseBackend::Postgres`](crate::backend::DatabaseBackend)
//! decides); the single process keeps its in-process behaviour.

use std::collections::HashMap;

use crate::dialect::{Sql, now_ms};
use crate::executor::{DbExec, DbRow, ExecError};
use crate::transfer::Value;

/// One row of `FerrofinSyncPlayGroups`: a group's durable state.
///
/// `state` and `play_queue` are JSON written by the SyncPlay manager; times are
/// database milliseconds.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct GroupRecord {
    /// The group id, as the hyphenated GUID text the manager holds.
    pub id: String,
    /// The user-facing group name.
    pub name: Option<String>,
    /// The group state JSON (state, position, wait deadline, member extras).
    pub state: String,
    /// The play queue JSON.
    pub play_queue: String,
    /// When the group was created, in database milliseconds.
    pub created_at_ms: i64,
    /// When it was last written, in database milliseconds.
    pub updated_at_ms: i64,
    /// The optimistic-concurrency version, only ever increased.
    pub row_version: i64,
}

/// One row of `FerrofinSyncPlayMembers`: a session's membership in a group.
///
/// The unique index on `SessionId` is the design's "one session, one group".
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MemberRecord {
    /// The group the session belongs to.
    pub group_id: String,
    /// The session id.
    pub session_id: String,
    /// The signed-in user behind the session, in Jellyfin's stored GUID form.
    pub user_id: Option<String>,
    /// The user's name (`None` for an API key's session).
    pub user_name: Option<String>,
    /// When the session joined, in database milliseconds.
    pub joined_at_ms: i64,
}

/// A value a query needs but the backend did not return.
fn required_text(row: &DbRow, column: &str) -> Result<String, ExecError> {
    row.text(column)
        .map(ToOwned::to_owned)
        .ok_or_else(|| ExecError::MissingColumn(column.to_owned()))
}

/// An integer a query needs but the backend did not return.
fn required_integer(row: &DbRow, column: &str) -> Result<i64, ExecError> {
    row.integer(column)
        .ok_or_else(|| ExecError::MissingColumn(column.to_owned()))
}

/// Binds an optional text, typed on PostgreSQL so a NULL has a type.
fn bind_optional_text(sql: &mut Sql, value: Option<&str>) {
    match value {
        Some(text) => {
            sql.bind(Value::Text(text.to_owned()));
        }
        None => {
            sql.bind_typed(Value::Null, "text");
        }
    }
}

/// Every column of `FerrofinSyncPlayGroups`, in table order.
const GROUP_COLUMNS: &str = r#""Id", "Name", "State", "PlayQueue", "CreatedAtMs",
    "UpdatedAtMs", "RowVersion""#;

/// Every column of `FerrofinSyncPlayMembers`, in table order.
const MEMBER_COLUMNS: &str = r#""GroupId", "SessionId", "UserId", "UserName", "JoinedAtMs""#;

impl GroupRecord {
    /// Reads one row of the group projection.
    fn from_row(row: &DbRow) -> Result<Self, ExecError> {
        Ok(Self {
            id: required_text(row, "Id")?,
            name: row.text("Name").map(ToOwned::to_owned),
            state: required_text(row, "State")?,
            play_queue: required_text(row, "PlayQueue")?,
            created_at_ms: required_integer(row, "CreatedAtMs")?,
            updated_at_ms: required_integer(row, "UpdatedAtMs")?,
            row_version: required_integer(row, "RowVersion")?,
        })
    }
}

impl MemberRecord {
    /// Reads one row of the member projection.
    fn from_row(row: &DbRow) -> Result<Self, ExecError> {
        Ok(Self {
            group_id: required_text(row, "GroupId")?,
            session_id: required_text(row, "SessionId")?,
            user_id: row.text("UserId").map(ToOwned::to_owned),
            user_name: row.text("UserName").map(ToOwned::to_owned),
            joined_at_ms: required_integer(row, "JoinedAtMs")?,
        })
    }
}

/// Every group row, by id.
///
/// # Errors
/// A database error.
pub async fn groups(exec: &mut impl DbExec) -> Result<Vec<GroupRecord>, ExecError> {
    let rows = exec
        .fetch_all(&Sql::new(format!(
            r#"SELECT {GROUP_COLUMNS} FROM "FerrofinSyncPlayGroups" ORDER BY "Id""#
        )))
        .await?;
    rows.iter().map(GroupRecord::from_row).collect()
}

/// Every member row, by group and session.
///
/// # Errors
/// A database error.
pub async fn members(exec: &mut impl DbExec) -> Result<Vec<MemberRecord>, ExecError> {
    let rows = exec
        .fetch_all(&Sql::new(format!(
            r#"SELECT {MEMBER_COLUMNS} FROM "FerrofinSyncPlayMembers"
               ORDER BY "GroupId", "SessionId""#
        )))
        .await?;
    rows.iter().map(MemberRecord::from_row).collect()
}

/// How many groups there are.
///
/// # Errors
/// A database error.
pub async fn group_count(exec: &mut impl DbExec) -> Result<i64, ExecError> {
    let rows = exec
        .fetch_all(&Sql::new(
            r#"SELECT COUNT(*) AS "Total" FROM "FerrofinSyncPlayGroups""#,
        ))
        .await?;
    rows.first()
        .map_or(Ok(0), |row| required_integer(row, "Total"))
}

/// Writes the whole registry: upserts every group (bumping `RowVersion`),
/// deletes the groups that are gone, and replaces the member rows.
///
/// The caller holds the cross-pod `syncplay` lock, so the registry it saved is
/// the only writer: replacing the member table wholesale is safe and keeps the
/// unique `SessionId` index satisfied while a session moves groups.
///
/// # Errors
/// A database error.
pub async fn save_all(
    exec: &mut impl DbExec,
    groups: &[(GroupRecord, Vec<MemberRecord>)],
) -> Result<(), ExecError> {
    let now = now_ms(exec.dialect());
    let existing = exec
        .fetch_all(&Sql::new(
            r#"SELECT "Id", "RowVersion" FROM "FerrofinSyncPlayGroups""#,
        ))
        .await?;
    let versions: HashMap<String, i64> = existing
        .iter()
        .filter_map(|row| {
            Some((
                row.text("Id")?.to_owned(),
                row.integer("RowVersion").unwrap_or(0),
            ))
        })
        .collect();

    for (group, _) in groups {
        if let Some(version) = versions.get(&group.id) {
            let mut update = Sql::new(format!(
                r#"UPDATE "FerrofinSyncPlayGroups"
                      SET "Name" = ?, "State" = ?, "PlayQueue" = ?,
                          "UpdatedAtMs" = {now}, "RowVersion" = ?
                    WHERE "Id" = ?"#
            ));
            bind_optional_text(&mut update, group.name.as_deref());
            update.bind(Value::Text(group.state.clone()));
            update.bind(Value::Text(group.play_queue.clone()));
            update.bind(Value::Integer(version + 1));
            update.bind(Value::Text(group.id.clone()));
            exec.execute(&update).await?;
        } else {
            let mut insert = Sql::new(format!(
                r#"INSERT INTO "FerrofinSyncPlayGroups"
                       ("Id", "Name", "State", "PlayQueue", "CreatedAtMs",
                        "UpdatedAtMs", "RowVersion")
                   VALUES (?, ?, ?, ?, ?, {now}, 0)"#
            ));
            insert.bind(Value::Text(group.id.clone()));
            bind_optional_text(&mut insert, group.name.as_deref());
            insert.bind(Value::Text(group.state.clone()));
            insert.bind(Value::Text(group.play_queue.clone()));
            insert.bind(Value::Integer(group.created_at_ms));
            exec.execute(&insert).await?;
        }
    }

    // Delete the groups the registry no longer has (members cascade).
    let kept: std::collections::HashSet<&str> =
        groups.iter().map(|(group, _)| group.id.as_str()).collect();
    for id in versions.keys() {
        if !kept.contains(id.as_str()) {
            let mut delete = Sql::new(r#"DELETE FROM "FerrofinSyncPlayGroups" WHERE "Id" = ?"#);
            delete.bind(Value::Text(id.clone()));
            exec.execute(&delete).await?;
        }
    }

    // Members: one session is in at most one group, so replace them together.
    exec.execute(&Sql::new(r#"DELETE FROM "FerrofinSyncPlayMembers""#))
        .await?;
    for (_, members) in groups {
        for member in members {
            let mut insert = Sql::new(
                r#"INSERT INTO "FerrofinSyncPlayMembers"
                       ("GroupId", "SessionId", "UserId", "UserName", "JoinedAtMs")
                   VALUES (?, ?, ?, ?, ?)"#,
            );
            insert.bind(Value::Text(member.group_id.clone()));
            insert.bind(Value::Text(member.session_id.clone()));
            bind_optional_text(&mut insert, member.user_id.as_deref());
            bind_optional_text(&mut insert, member.user_name.as_deref());
            insert.bind(Value::Integer(member.joined_at_ms));
            exec.execute(&insert).await?;
        }
    }
    Ok(())
}

/// Deletes one group (its members cascade).
///
/// # Errors
/// A database error.
pub async fn delete_group(exec: &mut impl DbExec, id: &str) -> Result<u64, ExecError> {
    let mut delete = Sql::new(r#"DELETE FROM "FerrofinSyncPlayGroups" WHERE "Id" = ?"#);
    delete.bind(Value::Text(id.to_owned()));
    exec.execute(&delete).await
}

/// Removes the members whose session is gone or past its idle window: a pod
/// that died leaves its members behind, and the session row's expiry is what
/// says they are gone (section 4.2 of the design).
///
/// # Errors
/// A database error.
pub async fn prune_expired_members(exec: &mut impl DbExec) -> Result<u64, ExecError> {
    let now = now_ms(exec.dialect());
    exec.execute(&Sql::new(format!(
        r#"DELETE FROM "FerrofinSyncPlayMembers"
            WHERE "SessionId" NOT IN (
                SELECT "Id" FROM "FerrofinSessions" WHERE "ExpiresAtMs" > {now})"#
    )))
    .await
}

/// Deletes the groups no member is left in.
///
/// # Errors
/// A database error.
pub async fn delete_empty_groups(exec: &mut impl DbExec) -> Result<u64, ExecError> {
    exec.execute(&Sql::new(
        r#"DELETE FROM "FerrofinSyncPlayGroups"
            WHERE "Id" NOT IN (SELECT "GroupId" FROM "FerrofinSyncPlayMembers")"#,
    ))
    .await
}
