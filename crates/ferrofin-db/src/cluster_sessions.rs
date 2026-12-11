//! The HA session tables' SQL: the live session pool and the live-stream
//! consumers.
//!
//! The tables are created by migration `0057_cluster_sessions.sql`; the cluster
//! runtime that drives them lives in `ferrofin-core` and `ferrofin-cluster`
//! (`docs/investigations/postgres-ha-state-design.md`, sections 4.2 and 4.3).
//! Everything here runs through the neutral executor ([`DbExec`]) so the same
//! statements run on SQLite and PostgreSQL, and every deadline is compared with
//! the database clock ([`now_ms`]), never a process clock: a deadline written by
//! one pod is valid on every pod (HA-15).
//!
//! On SQLite the tables exist and the functions work, but the server keeps its
//! single-process session maps ([`DatabaseBackend::Postgres`](crate::backend::DatabaseBackend)
//! decides); the single process keeps its in-process behaviour.

use crate::dialect::{Sql, now_ms};
use crate::executor::{DbExec, DbRow, ExecError};
use crate::transfer::Value;

/// Every column of `FerrofinSessions`, in table order.
const SESSION_COLUMNS: &str = r#""Id", "SessionKey", "UserId", "UserName", "Client", "DeviceId",
    "DeviceName", "ApplicationVersion", "RemoteEndPoint", "ServerId", "OwnerInstanceId",
    "OwnerExpiresAtMs", "SocketCount", "Capabilities", "PlayState", "NowPlayingItemId",
    "NowPlayingItem", "NowViewingItem", "PlaylistItemId", "NowPlayingQueue", "TranscodingInfo",
    "AdditionalUsers", "UserPrimaryImageTag", "HasCustomDeviceName", "IsPlaying",
    "LastActivityAtMs", "LastPlaybackCheckInAtMs", "LastPausedAtMs", "HeartbeatAtMs",
    "ExpiresAtMs", "RowVersion""#;

/// The same columns, but each one qualified with the table name, for the
/// `ON CONFLICT` update where `excluded` and the stored row must be told apart.
const SESSION_COLUMNS_QUALIFIED: &str = r#""FerrofinSessions"."Id", "FerrofinSessions"."SessionKey",
    "FerrofinSessions"."UserId", "FerrofinSessions"."UserName", "FerrofinSessions"."Client",
    "FerrofinSessions"."DeviceId", "FerrofinSessions"."DeviceName",
    "FerrofinSessions"."ApplicationVersion", "FerrofinSessions"."RemoteEndPoint",
    "FerrofinSessions"."ServerId", "FerrofinSessions"."OwnerInstanceId",
    "FerrofinSessions"."OwnerExpiresAtMs", "FerrofinSessions"."SocketCount",
    "FerrofinSessions"."Capabilities", "FerrofinSessions"."PlayState",
    "FerrofinSessions"."NowPlayingItemId", "FerrofinSessions"."NowPlayingItem",
    "FerrofinSessions"."NowViewingItem", "FerrofinSessions"."PlaylistItemId",
    "FerrofinSessions"."NowPlayingQueue", "FerrofinSessions"."TranscodingInfo",
    "FerrofinSessions"."AdditionalUsers", "FerrofinSessions"."UserPrimaryImageTag",
    "FerrofinSessions"."HasCustomDeviceName", "FerrofinSessions"."IsPlaying",
    "FerrofinSessions"."LastActivityAtMs", "FerrofinSessions"."LastPlaybackCheckInAtMs",
    "FerrofinSessions"."LastPausedAtMs", "FerrofinSessions"."HeartbeatAtMs",
    "FerrofinSessions"."ExpiresAtMs", "FerrofinSessions"."RowVersion""#;

/// One row of `FerrofinSessions`: a live session as the database holds it.
///
/// Times are database milliseconds. The JSON columns hold the exact DTO JSON
/// (`"{}"` / `"[]"` when empty), and a `None` text is a typed SQL `NULL`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SessionRecord {
    /// `md5(SessionKey)`, the session id the code derives.
    pub id: String,
    /// The ordinal-ignore-case key (`app + deviceId + userId`), one casing.
    pub session_key: String,
    /// The signed-in user, in Jellyfin's stored GUID form; `None` = no user.
    pub user_id: Option<String>,
    /// The user's name at the last touch.
    pub user_name: Option<String>,
    /// The client application name.
    pub client: Option<String>,
    /// The device id from the request headers.
    pub device_id: String,
    /// The device's display name.
    pub device_name: Option<String>,
    /// The client application version.
    pub application_version: Option<String>,
    /// The request's remote address.
    pub remote_end_point: Option<String>,
    /// This server's stable id.
    pub server_id: Option<String>,
    /// The pod holding the live socket(s).
    pub owner_instance_id: Option<String>,
    /// When that ownership lapses, in database milliseconds (0 = unowned).
    pub owner_expires_at_ms: i64,
    /// How many sockets the owner holds (0 = none).
    pub socket_count: i64,
    /// `ClientCapabilities` JSON.
    pub capabilities: String,
    /// `PlayerStateInfo` JSON.
    pub play_state: String,
    /// The item the session shows as playing, in Jellyfin's stored GUID form.
    pub now_playing_item_id: Option<String>,
    /// The now-playing item's persisted projection JSON.
    pub now_playing_item: Option<String>,
    /// `NowViewingItem` (`BaseItemDto`) JSON.
    pub now_viewing_item: Option<String>,
    /// The playlist item id of the last report.
    pub playlist_item_id: Option<String>,
    /// `NowPlayingQueue` (`QueueItem` array) JSON.
    pub now_playing_queue: String,
    /// `TranscodingInfo` JSON.
    pub transcoding_info: Option<String>,
    /// Additional users (`SessionUserInfo` array) JSON.
    pub additional_users: String,
    /// The primary user's profile-image tag.
    pub user_primary_image_tag: Option<String>,
    /// Whether the device name was set by the user (0/1).
    pub has_custom_device_name: i64,
    /// Whether automatic progress is running (0/1).
    pub is_playing: i64,
    /// The last request on the session, in database milliseconds.
    pub last_activity_at_ms: i64,
    /// The last playback report that checked in, in database milliseconds.
    pub last_playback_check_in_at_ms: i64,
    /// When playback was paused, in database milliseconds.
    pub last_paused_at_ms: Option<i64>,
    /// The owner's last heartbeat, in database milliseconds.
    pub heartbeat_at_ms: i64,
    /// When the session goes idle, in database milliseconds.
    pub expires_at_ms: i64,
    /// The optimistic-concurrency version, only ever increased.
    pub row_version: i64,
}

/// One row of `FerrofinLiveStreamSessions`: a session consuming a live stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveStreamSessionRecord {
    /// The open live stream.
    pub live_stream_id: String,
    /// The session watching it.
    pub session_id: String,
    /// The play session id the client reports for it.
    pub play_session_id: String,
}

/// What releasing a viewer from a live stream did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleasedViewers {
    /// The pairings the release removed.
    pub removed: Vec<(String, String)>,
    /// How many pairings the stream still has afterwards.
    pub remaining: i64,
}

fn required_text(row: &DbRow, column: &str) -> Result<String, ExecError> {
    row.text(column)
        .map(ToOwned::to_owned)
        .ok_or_else(|| ExecError::MissingColumn(column.to_owned()))
}

fn required_integer(row: &DbRow, column: &str) -> Result<i64, ExecError> {
    row.integer(column)
        .ok_or_else(|| ExecError::MissingColumn(column.to_owned()))
}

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

fn bind_optional_integer(sql: &mut Sql, value: Option<i64>) {
    match value {
        Some(integer) => {
            sql.bind(Value::Integer(integer));
        }
        None => {
            sql.bind_typed(Value::Null, "bigint");
        }
    }
}

/// The 31 placeholders of one session record, in [`SESSION_COLUMNS`] order.
fn bind_record(sql: &mut Sql, record: &SessionRecord) {
    sql.bind(Value::Text(record.id.clone()));
    sql.bind(Value::Text(record.session_key.clone()));
    bind_optional_text(sql, record.user_id.as_deref());
    bind_optional_text(sql, record.user_name.as_deref());
    bind_optional_text(sql, record.client.as_deref());
    sql.bind(Value::Text(record.device_id.clone()));
    bind_optional_text(sql, record.device_name.as_deref());
    bind_optional_text(sql, record.application_version.as_deref());
    bind_optional_text(sql, record.remote_end_point.as_deref());
    bind_optional_text(sql, record.server_id.as_deref());
    bind_optional_text(sql, record.owner_instance_id.as_deref());
    sql.bind(Value::Integer(record.owner_expires_at_ms));
    sql.bind(Value::Integer(record.socket_count));
    sql.bind(Value::Text(record.capabilities.clone()));
    sql.bind(Value::Text(record.play_state.clone()));
    bind_optional_text(sql, record.now_playing_item_id.as_deref());
    bind_optional_text(sql, record.now_playing_item.as_deref());
    bind_optional_text(sql, record.now_viewing_item.as_deref());
    bind_optional_text(sql, record.playlist_item_id.as_deref());
    sql.bind(Value::Text(record.now_playing_queue.clone()));
    bind_optional_text(sql, record.transcoding_info.as_deref());
    sql.bind(Value::Text(record.additional_users.clone()));
    bind_optional_text(sql, record.user_primary_image_tag.as_deref());
    sql.bind(Value::Integer(record.has_custom_device_name));
    sql.bind(Value::Integer(record.is_playing));
    sql.bind(Value::Integer(record.last_activity_at_ms));
    sql.bind(Value::Integer(record.last_playback_check_in_at_ms));
    bind_optional_integer(sql, record.last_paused_at_ms);
    sql.bind(Value::Integer(record.heartbeat_at_ms));
    sql.bind(Value::Integer(record.expires_at_ms));
    sql.bind(Value::Integer(record.row_version));
}

/// The 31 `?` placeholders of one session record.
fn record_placeholders() -> String {
    vec!["?"; 31].join(", ")
}

impl SessionRecord {
    /// Reads one session row.
    fn from_row(row: &DbRow) -> Result<Self, ExecError> {
        Ok(Self {
            id: required_text(row, "Id")?,
            session_key: required_text(row, "SessionKey")?,
            user_id: row.text("UserId").map(ToOwned::to_owned),
            user_name: row.text("UserName").map(ToOwned::to_owned),
            client: row.text("Client").map(ToOwned::to_owned),
            device_id: required_text(row, "DeviceId")?,
            device_name: row.text("DeviceName").map(ToOwned::to_owned),
            application_version: row.text("ApplicationVersion").map(ToOwned::to_owned),
            remote_end_point: row.text("RemoteEndPoint").map(ToOwned::to_owned),
            server_id: row.text("ServerId").map(ToOwned::to_owned),
            owner_instance_id: row.text("OwnerInstanceId").map(ToOwned::to_owned),
            owner_expires_at_ms: required_integer(row, "OwnerExpiresAtMs")?,
            socket_count: required_integer(row, "SocketCount")?,
            capabilities: required_text(row, "Capabilities")?,
            play_state: required_text(row, "PlayState")?,
            now_playing_item_id: row.text("NowPlayingItemId").map(ToOwned::to_owned),
            now_playing_item: row.text("NowPlayingItem").map(ToOwned::to_owned),
            now_viewing_item: row.text("NowViewingItem").map(ToOwned::to_owned),
            playlist_item_id: row.text("PlaylistItemId").map(ToOwned::to_owned),
            now_playing_queue: required_text(row, "NowPlayingQueue")?,
            transcoding_info: row.text("TranscodingInfo").map(ToOwned::to_owned),
            additional_users: required_text(row, "AdditionalUsers")?,
            user_primary_image_tag: row.text("UserPrimaryImageTag").map(ToOwned::to_owned),
            has_custom_device_name: required_integer(row, "HasCustomDeviceName")?,
            is_playing: required_integer(row, "IsPlaying")?,
            last_activity_at_ms: required_integer(row, "LastActivityAtMs")?,
            last_playback_check_in_at_ms: required_integer(row, "LastPlaybackCheckInAtMs")?,
            last_paused_at_ms: row.integer("LastPausedAtMs"),
            heartbeat_at_ms: required_integer(row, "HeartbeatAtMs")?,
            expires_at_ms: required_integer(row, "ExpiresAtMs")?,
            row_version: required_integer(row, "RowVersion")?,
        })
    }
}

impl LiveStreamSessionRecord {
    fn from_row(row: &DbRow) -> Result<Self, ExecError> {
        Ok(Self {
            live_stream_id: required_text(row, "LiveStreamId")?,
            session_id: required_text(row, "SessionId")?,
            play_session_id: required_text(row, "PlaySessionId")?,
        })
    }
}

/// Inserts a session, or updates the row with the same `SessionKey` and
/// returns it with its version bumped.
///
/// The unique key makes this the first-contact and every-later-touch write:
/// the id is `md5` of the key, so a reconnect lands on the same row.
///
/// # Errors
/// A database error.
pub async fn upsert(
    exec: &mut impl DbExec,
    record: &SessionRecord,
) -> Result<SessionRecord, ExecError> {
    let mut sql = Sql::new(format!(
        r#"INSERT INTO "FerrofinSessions" ({SESSION_COLUMNS})
           VALUES ({})
           ON CONFLICT ("SessionKey") DO UPDATE SET
               "Id" = excluded."Id",
               "UserId" = excluded."UserId",
               "UserName" = excluded."UserName",
               "Client" = excluded."Client",
               "DeviceId" = excluded."DeviceId",
               "DeviceName" = excluded."DeviceName",
               "ApplicationVersion" = excluded."ApplicationVersion",
               "RemoteEndPoint" = excluded."RemoteEndPoint",
               "ServerId" = excluded."ServerId",
               "OwnerInstanceId" = excluded."OwnerInstanceId",
               "OwnerExpiresAtMs" = excluded."OwnerExpiresAtMs",
               "SocketCount" = excluded."SocketCount",
               "Capabilities" = excluded."Capabilities",
               "PlayState" = excluded."PlayState",
               "NowPlayingItemId" = excluded."NowPlayingItemId",
               "NowPlayingItem" = excluded."NowPlayingItem",
               "NowViewingItem" = excluded."NowViewingItem",
               "PlaylistItemId" = excluded."PlaylistItemId",
               "NowPlayingQueue" = excluded."NowPlayingQueue",
               "TranscodingInfo" = excluded."TranscodingInfo",
               "AdditionalUsers" = excluded."AdditionalUsers",
               "UserPrimaryImageTag" = excluded."UserPrimaryImageTag",
               "HasCustomDeviceName" = excluded."HasCustomDeviceName",
               "IsPlaying" = excluded."IsPlaying",
               "LastActivityAtMs" = excluded."LastActivityAtMs",
               "LastPlaybackCheckInAtMs" = excluded."LastPlaybackCheckInAtMs",
               "LastPausedAtMs" = excluded."LastPausedAtMs",
               "HeartbeatAtMs" = excluded."HeartbeatAtMs",
               "ExpiresAtMs" = excluded."ExpiresAtMs",
               "RowVersion" = "FerrofinSessions"."RowVersion" + 1
           RETURNING {SESSION_COLUMNS_QUALIFIED}"#,
        record_placeholders()
    ));
    bind_record(&mut sql, record);
    let rows = exec.fetch_all(&sql).await?;
    rows.first()
        .ok_or_else(|| ExecError::MissingColumn("Id".to_owned()))
        .and_then(SessionRecord::from_row)
}

/// The live session with `session_key`, if any.
///
/// A row past its idle window is invisible at once, even before the sweep
/// deletes it.
///
/// # Errors
/// A database error.
pub async fn by_key(
    exec: &mut impl DbExec,
    session_key: &str,
) -> Result<Option<SessionRecord>, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"SELECT {SESSION_COLUMNS} FROM "FerrofinSessions"
           WHERE "SessionKey" = ? AND "ExpiresAtMs" > {now}"#
    ));
    sql.bind(Value::Text(session_key.to_owned()));
    let rows = exec.fetch_all(&sql).await?;
    rows.first().map(SessionRecord::from_row).transpose()
}

/// The live session with `id`, if any.
///
/// # Errors
/// A database error.
pub async fn by_id(exec: &mut impl DbExec, id: &str) -> Result<Option<SessionRecord>, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"SELECT {SESSION_COLUMNS} FROM "FerrofinSessions"
           WHERE "Id" = ? AND "ExpiresAtMs" > {now}"#
    ));
    sql.bind(Value::Text(id.to_owned()));
    let rows = exec.fetch_all(&sql).await?;
    rows.first().map(SessionRecord::from_row).transpose()
}

/// Every live session, in id order.
///
/// # Errors
/// A database error.
pub async fn live(exec: &mut impl DbExec) -> Result<Vec<SessionRecord>, ExecError> {
    let now = now_ms(exec.dialect());
    let rows = exec
        .fetch_all(&Sql::new(format!(
            r#"SELECT {SESSION_COLUMNS} FROM "FerrofinSessions"
               WHERE "ExpiresAtMs" > {now} ORDER BY "Id""#
        )))
        .await?;
    rows.iter().map(SessionRecord::from_row).collect()
}

/// Updates one session if it is still at `expected_version`, and returns the
/// new row. Zero rows means another writer won: re-read and retry.
///
/// # Errors
/// A database error.
pub async fn update(
    exec: &mut impl DbExec,
    record: &SessionRecord,
    expected_version: i64,
) -> Result<Option<SessionRecord>, ExecError> {
    let mut sql = Sql::new(format!(
        r#"UPDATE "FerrofinSessions" SET
               "UserId" = ?, "UserName" = ?, "Client" = ?, "DeviceId" = ?, "DeviceName" = ?,
               "ApplicationVersion" = ?, "RemoteEndPoint" = ?, "ServerId" = ?,
               "OwnerInstanceId" = ?, "OwnerExpiresAtMs" = ?, "SocketCount" = ?,
               "Capabilities" = ?, "PlayState" = ?, "NowPlayingItemId" = ?,
               "NowPlayingItem" = ?, "NowViewingItem" = ?, "PlaylistItemId" = ?,
               "NowPlayingQueue" = ?, "TranscodingInfo" = ?, "AdditionalUsers" = ?,
               "UserPrimaryImageTag" = ?, "HasCustomDeviceName" = ?, "IsPlaying" = ?,
               "LastActivityAtMs" = ?, "LastPlaybackCheckInAtMs" = ?, "LastPausedAtMs" = ?,
               "HeartbeatAtMs" = ?, "ExpiresAtMs" = ?, "RowVersion" = "RowVersion" + 1
           WHERE "Id" = ? AND "RowVersion" = ?
           RETURNING {SESSION_COLUMNS}"#
    ));
    bind_optional_text(&mut sql, record.user_id.as_deref());
    bind_optional_text(&mut sql, record.user_name.as_deref());
    bind_optional_text(&mut sql, record.client.as_deref());
    sql.bind(Value::Text(record.device_id.clone()));
    bind_optional_text(&mut sql, record.device_name.as_deref());
    bind_optional_text(&mut sql, record.application_version.as_deref());
    bind_optional_text(&mut sql, record.remote_end_point.as_deref());
    bind_optional_text(&mut sql, record.server_id.as_deref());
    bind_optional_text(&mut sql, record.owner_instance_id.as_deref());
    sql.bind(Value::Integer(record.owner_expires_at_ms));
    sql.bind(Value::Integer(record.socket_count));
    sql.bind(Value::Text(record.capabilities.clone()));
    sql.bind(Value::Text(record.play_state.clone()));
    bind_optional_text(&mut sql, record.now_playing_item_id.as_deref());
    bind_optional_text(&mut sql, record.now_playing_item.as_deref());
    bind_optional_text(&mut sql, record.now_viewing_item.as_deref());
    bind_optional_text(&mut sql, record.playlist_item_id.as_deref());
    sql.bind(Value::Text(record.now_playing_queue.clone()));
    bind_optional_text(&mut sql, record.transcoding_info.as_deref());
    sql.bind(Value::Text(record.additional_users.clone()));
    bind_optional_text(&mut sql, record.user_primary_image_tag.as_deref());
    sql.bind(Value::Integer(record.has_custom_device_name));
    sql.bind(Value::Integer(record.is_playing));
    sql.bind(Value::Integer(record.last_activity_at_ms));
    sql.bind(Value::Integer(record.last_playback_check_in_at_ms));
    bind_optional_integer(&mut sql, record.last_paused_at_ms);
    sql.bind(Value::Integer(record.heartbeat_at_ms));
    sql.bind(Value::Integer(record.expires_at_ms));
    sql.bind(Value::Text(record.id.clone()));
    sql.bind(Value::Integer(expected_version));
    let rows = exec.fetch_all(&sql).await?;
    rows.first().map(SessionRecord::from_row).transpose()
}

/// Refreshes one session's activity and idle deadline from the database clock.
///
/// Returns zero rows for a session that no longer exists.
///
/// # Errors
/// A database error.
pub async fn touch(exec: &mut impl DbExec, id: &str, idle_ms: i64) -> Result<u64, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"UPDATE "FerrofinSessions"
              SET "LastActivityAtMs" = {now}, "HeartbeatAtMs" = {now},
                  "ExpiresAtMs" = {now} + ?, "RowVersion" = "RowVersion" + 1
            WHERE "Id" = ?"#
    ));
    sql.bind(Value::Integer(idle_ms));
    sql.bind(Value::Text(id.to_owned()));
    exec.execute(&sql).await
}

/// Makes `instance_id` the session's owner until `owner_ttl_ms` from now, and
/// counts one socket.
///
/// # Errors
/// A database error.
pub async fn claim_owner(
    exec: &mut impl DbExec,
    id: &str,
    instance_id: &str,
    owner_ttl_ms: i64,
) -> Result<u64, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"UPDATE "FerrofinSessions"
              SET "OwnerInstanceId" = ?, "OwnerExpiresAtMs" = {now} + ?,
                  "SocketCount" = "SocketCount" + 1, "HeartbeatAtMs" = {now},
                  "RowVersion" = "RowVersion" + 1
            WHERE "Id" = ?"#
    ));
    sql.bind(Value::Text(instance_id.to_owned()));
    sql.bind(Value::Integer(owner_ttl_ms));
    sql.bind(Value::Text(id.to_owned()));
    exec.execute(&sql).await
}

/// Refreshes an owner's heartbeat without changing the socket count.
///
/// # Errors
/// A database error.
pub async fn heartbeat_owner(
    exec: &mut impl DbExec,
    id: &str,
    instance_id: &str,
    owner_ttl_ms: i64,
) -> Result<u64, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"UPDATE "FerrofinSessions"
              SET "OwnerExpiresAtMs" = {now} + ?, "HeartbeatAtMs" = {now},
                  "RowVersion" = "RowVersion" + 1
            WHERE "Id" = ? AND "OwnerInstanceId" = ?"#
    ));
    sql.bind(Value::Integer(owner_ttl_ms));
    sql.bind(Value::Text(id.to_owned()));
    sql.bind(Value::Text(instance_id.to_owned()));
    exec.execute(&sql).await
}

/// Drops one socket from the session's owner; the last one clears ownership.
///
/// # Errors
/// A database error.
pub async fn release_socket(exec: &mut impl DbExec, id: &str) -> Result<u64, ExecError> {
    let mut sql = Sql::new(
        r#"UPDATE "FerrofinSessions"
              SET "SocketCount" = CASE WHEN "SocketCount" > 0 THEN "SocketCount" - 1 ELSE 0 END,
                  "OwnerInstanceId" = CASE WHEN "SocketCount" <= 1 THEN NULL ELSE "OwnerInstanceId" END,
                  "OwnerExpiresAtMs" = CASE WHEN "SocketCount" <= 1 THEN 0 ELSE "OwnerExpiresAtMs" END,
                  "RowVersion" = "RowVersion" + 1
            WHERE "Id" = ?"#,
    );
    sql.bind(Value::Text(id.to_owned()));
    exec.execute(&sql).await
}

/// Clears every owner whose heartbeat lapsed and returns how many it cleared.
///
/// The row itself stays: the session lives until its idle window, so a
/// restarting client reconnects to the same id.
///
/// # Errors
/// A database error.
pub async fn expire_owners(exec: &mut impl DbExec) -> Result<u64, ExecError> {
    let now = now_ms(exec.dialect());
    exec.execute(&Sql::new(format!(
        r#"UPDATE "FerrofinSessions"
              SET "OwnerInstanceId" = NULL, "OwnerExpiresAtMs" = 0, "SocketCount" = 0,
                  "RowVersion" = "RowVersion" + 1
            WHERE "OwnerInstanceId" IS NOT NULL AND "OwnerExpiresAtMs" <= {now}"#
    )))
    .await
}

/// How many live sessions `user_id` holds, for the admission limit.
///
/// # Errors
/// A database error.
pub async fn count_for_user(exec: &mut impl DbExec, user_id: &str) -> Result<i64, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"SELECT COUNT(*) AS "Total" FROM "FerrofinSessions"
           WHERE "UserId" = ? AND "ExpiresAtMs" > {now}"#
    ));
    sql.bind(Value::Text(user_id.to_owned()));
    let rows = exec.fetch_all(&sql).await?;
    rows.first()
        .map_or(Ok(0), |row| required_integer(row, "Total"))
}

/// Serialises an admission decision across pods for one user.
///
/// PostgreSQL takes the transaction-scoped advisory lock; SQLite already has
/// one writer connection, so it needs nothing. The caller counts and inserts
/// inside the same transaction, then commits.
///
/// # Errors
/// A database error.
pub async fn lock_admission(exec: &mut impl DbExec, user_id: &str) -> Result<(), ExecError> {
    if exec.dialect() != crate::backend::DbDialect::Postgres {
        return Ok(());
    }
    // A stable 64-bit key from the user's stored GUID text.
    let key = admission_key(user_id);
    let mut sql = Sql::new("SELECT pg_advisory_xact_lock(?)");
    sql.bind(Value::Integer(key));
    exec.execute(&sql).await?;
    Ok(())
}

/// The advisory-lock key of one user: a 63-bit FNV-1a of the GUID text so every
/// pod computes the same number (PostgreSQL's `hashtext` is not guaranteed
/// stable across versions).
fn admission_key(user_id: &str) -> i64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in user_id.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    i64::try_from(hash & 0x7fff_ffff_ffff_ffff).unwrap_or(i64::MAX)
}

/// Deletes up to `limit` sessions whose idle window passed, and returns their
/// ids in deletion order so the caller can run the end-of-session cleanup.
///
/// # Errors
/// A database error.
pub async fn expire_sessions(exec: &mut impl DbExec, limit: i64) -> Result<Vec<String>, ExecError> {
    let now = now_ms(exec.dialect());
    let mut sql = Sql::new(format!(
        r#"DELETE FROM "FerrofinSessions"
            WHERE "Id" IN (
                SELECT "Id" FROM "FerrofinSessions"
                 WHERE "ExpiresAtMs" <= {now} ORDER BY "ExpiresAtMs" LIMIT ?
            )
        RETURNING "Id""#
    ));
    sql.bind(Value::Integer(limit));
    let rows = exec.fetch_all(&sql).await?;
    rows.iter().map(|row| required_text(row, "Id")).collect()
}

/// Deletes one session by id and returns it, for a logout or a closed socket.
///
/// # Errors
/// A database error.
pub async fn delete(exec: &mut impl DbExec, id: &str) -> Result<Option<SessionRecord>, ExecError> {
    let mut sql = Sql::new(format!(
        r#"DELETE FROM "FerrofinSessions" WHERE "Id" = ? RETURNING {SESSION_COLUMNS}"#
    ));
    sql.bind(Value::Text(id.to_owned()));
    let rows = exec.fetch_all(&sql).await?;
    rows.first().map(SessionRecord::from_row).transpose()
}

/// Pairs a viewer with an open live stream.
///
/// A re-report with a new play-session id replaces the old pairing.
///
/// # Errors
/// A database error.
pub async fn add_live_stream_session(
    exec: &mut impl DbExec,
    live_stream_id: &str,
    session_id: &str,
    play_session_id: &str,
) -> Result<(), ExecError> {
    let mut sql = Sql::new(
        r#"INSERT INTO "FerrofinLiveStreamSessions" ("LiveStreamId", "SessionId", "PlaySessionId")
           VALUES (?, ?, ?)
           ON CONFLICT ("LiveStreamId", "SessionId") DO UPDATE SET
               "PlaySessionId" = excluded."PlaySessionId""#,
    );
    sql.bind(Value::Text(live_stream_id.to_owned()));
    sql.bind(Value::Text(session_id.to_owned()));
    sql.bind(Value::Text(play_session_id.to_owned()));
    exec.execute(&sql).await?;
    Ok(())
}

/// Releases a viewer from a live stream under either of its ids.
///
/// The pairing is load-bearing: a viewer is known by both its session id and
/// its play-session id, and one release drops both rows that name it, so a
/// duplicate `PlaybackStopped` cannot tear down a tuner another viewer still
/// holds. The returned `remaining` is what the caller checks before closing.
///
/// # Errors
/// A database error.
pub async fn release_live_stream_session(
    exec: &mut impl DbExec,
    live_stream_id: &str,
    first_id: &str,
    second_id: &str,
) -> Result<ReleasedViewers, ExecError> {
    let mut delete = Sql::new(
        r#"DELETE FROM "FerrofinLiveStreamSessions"
            WHERE "LiveStreamId" = ? AND ("SessionId" = ? OR "PlaySessionId" = ?)
        RETURNING "SessionId", "PlaySessionId""#,
    );
    delete.bind(Value::Text(live_stream_id.to_owned()));
    delete.bind(Value::Text(first_id.to_owned()));
    delete.bind(Value::Text(second_id.to_owned()));
    let removed: Vec<(String, String)> = exec
        .fetch_all(&delete)
        .await?
        .iter()
        .map(|row| {
            Ok((
                required_text(row, "SessionId")?,
                required_text(row, "PlaySessionId")?,
            ))
        })
        .collect::<Result<_, ExecError>>()?;
    let mut count = Sql::new(
        r#"SELECT COUNT(*) AS "Total" FROM "FerrofinLiveStreamSessions" WHERE "LiveStreamId" = ?"#,
    );
    count.bind(Value::Text(live_stream_id.to_owned()));
    let rows = exec.fetch_all(&count).await?;
    let remaining = rows
        .first()
        .map_or(0, |row| row.integer("Total").unwrap_or(0));
    Ok(ReleasedViewers { removed, remaining })
}

/// Every viewer of `live_stream_id`.
///
/// # Errors
/// A database error.
pub async fn live_stream_sessions(
    exec: &mut impl DbExec,
    live_stream_id: &str,
) -> Result<Vec<LiveStreamSessionRecord>, ExecError> {
    let mut sql = Sql::new(
        r#"SELECT "LiveStreamId", "SessionId", "PlaySessionId" FROM "FerrofinLiveStreamSessions"
            WHERE "LiveStreamId" = ? ORDER BY "SessionId""#,
    );
    sql.bind(Value::Text(live_stream_id.to_owned()));
    let rows = exec.fetch_all(&sql).await?;
    rows.iter().map(LiveStreamSessionRecord::from_row).collect()
}

/// Every live stream `session_id` consumes.
///
/// # Errors
/// A database error.
pub async fn live_streams_for_session(
    exec: &mut impl DbExec,
    session_id: &str,
) -> Result<Vec<LiveStreamSessionRecord>, ExecError> {
    let mut sql = Sql::new(
        r#"SELECT "LiveStreamId", "SessionId", "PlaySessionId" FROM "FerrofinLiveStreamSessions"
            WHERE "SessionId" = ? ORDER BY "LiveStreamId""#,
    );
    sql.bind(Value::Text(session_id.to_owned()));
    let rows = exec.fetch_all(&sql).await?;
    rows.iter().map(LiveStreamSessionRecord::from_row).collect()
}

/// Drops every live-stream pairing of a session that ended, and returns the
/// stream ids it leaves with no viewer.
///
/// # Errors
/// A database error.
pub async fn release_session_from_live_streams(
    exec: &mut impl DbExec,
    session_id: &str,
) -> Result<Vec<String>, ExecError> {
    let mut streams = Sql::new(
        r#"SELECT DISTINCT "LiveStreamId" FROM "FerrofinLiveStreamSessions" WHERE "SessionId" = ?"#,
    );
    streams.bind(Value::Text(session_id.to_owned()));
    let stream_ids: Vec<String> = exec
        .fetch_all(&streams)
        .await?
        .iter()
        .map(|row| required_text(row, "LiveStreamId"))
        .collect::<Result<_, ExecError>>()?;
    let mut delete = Sql::new(r#"DELETE FROM "FerrofinLiveStreamSessions" WHERE "SessionId" = ?"#);
    delete.bind(Value::Text(session_id.to_owned()));
    exec.execute(&delete).await?;
    let mut empty = Vec::new();
    for stream_id in stream_ids {
        let mut count = Sql::new(
            r#"SELECT COUNT(*) AS "Total" FROM "FerrofinLiveStreamSessions" WHERE "LiveStreamId" = ?"#,
        );
        count.bind(Value::Text(stream_id.clone()));
        let rows = exec.fetch_all(&count).await?;
        if rows.first().and_then(|row| row.integer("Total")) == Some(0) {
            empty.push(stream_id);
        }
    }
    Ok(empty)
}

#[cfg(test)]
mod tests {
    use super::admission_key;

    #[test]
    fn admission_key_is_stable_and_fits_a_postgres_bigint() {
        let key = admission_key("0123456789abcdef0123456789abcdef");
        assert_eq!(key, admission_key("0123456789abcdef0123456789abcdef"));
        assert!(key >= 0, "the key must be a non-negative bigint");
        assert_ne!(key, admission_key("another-user"));
    }
}
