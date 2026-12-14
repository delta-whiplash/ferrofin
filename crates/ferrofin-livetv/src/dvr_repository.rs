//! Row reads and writes for the DVR — timers and recordings.
//!
//! The SQL boundary keeps raw queries in repository modules; the scheduler and
//! the recorder in [`crate::dvr`] and [`crate::manager`] compose these with the
//! capture logic and the DTO-service projection.
//!
//! Every statement runs through [`DbExec`], so one function serves SQLite and
//! PostgreSQL. Where a construct differs, the statement text takes the
//! dialect's spelling: SQLite's scalar `MAX` is PostgreSQL's `GREATEST`,
//! `COLLATE NOCASE` is [`nocase`], `json_each` is [`json_array_each`], and
//! SQLite's implicit `rowid` order is replaced by a stable stored key on
//! PostgreSQL (`PG-09`).

use chrono::{DateTime, Utc};
use ferrofin_db::Database;
use ferrofin_db::backend::DbDialect;
use ferrofin_db::dialect::{Sql, json_array_each, nocase};
use ferrofin_db::executor::{DbExec, DbRow, ExecError};
use ferrofin_db::store::{datetime_to_db, guid_to_db};
use ferrofin_db::transfer::Value;
use ferrofin_model::live_tv::{RecordingQuery, RecordingStatus, SeriesTimerInfoDto, TimerInfoDto};
use uuid::Uuid;

use ferrofin_traits::error::{ServiceError, db_err};

use crate::projection::RecordingRow;

/// The columns a recording read returns, joined to its channel for the
/// `ChannelName` `AddInfoToRecordingDto` sets from the channel item.
const RECORDING_SELECT: &str = r#"SELECT r."Id",r."ChannelId",r."TimerId",r."SeriesTimerId",
              r."Name",r."Overview",r."StartDate",r."EndDate",r."Status",r."Path",
              r."DateCreated",r."EpisodeTitle",r."ProductionYear",r."SeasonNumber",
              r."EpisodeNumber",r."ProgramId",r."ExternalProgramId",
              r."PrePaddingSeconds",r."PostPaddingSeconds",
              r."IsMovie",r."IsSeries",r."IsNews",r."IsKids",r."IsSports",
              r."IsLive",r."IsRepeat",r."IsPremiere",
              c."Name" AS "ChannelName"
       FROM "FerrofinLiveTvRecordings" r
       LEFT JOIN "FerrofinLiveTvChannels" c ON c."Id" = r."ChannelId""#;

/// A neutral executor error as the service error the SQLite path always raised.
pub(crate) fn exec_err(error: ExecError) -> ServiceError {
    db_err(error.into())
}

/// Runs `sql` on `executor`, returning the rows affected.
async fn run(executor: &mut dyn DbExec, sql: &Sql) -> Result<u64, ServiceError> {
    executor.execute(sql).await.map_err(exec_err)
}

/// Runs `sql` on `executor` and reads every row.
async fn read(executor: &mut dyn DbExec, sql: &Sql) -> Result<Vec<DbRow>, ServiceError> {
    executor.fetch_all(sql).await.map_err(exec_err)
}

/// The dialect's tie-break for SQLite's insertion order.
///
/// SQLite's implicit row order is `rowid`; PostgreSQL has none, so a stable
/// stored key (the primary key, or a timestamp then the key) stands in for it
/// (`PG-09` in `docs/investigations/postgres-ha-distributed.md`).
fn row_order(dialect: DbDialect, postgres: &'static str) -> &'static str {
    match dialect {
        DbDialect::Sqlite => "rowid",
        DbDialect::Postgres => postgres,
    }
}

/// Binds a nullable text value, naming its type on PostgreSQL.
fn bind_text(sql: &mut Sql, value: Option<&str>) {
    match value {
        Some(value) => sql.bind(Value::Text(value.to_owned())),
        None => sql.bind_typed(Value::Null, "text"),
    };
}

/// Binds a nullable integer value, naming its type on PostgreSQL.
fn bind_int(sql: &mut Sql, value: Option<i32>) {
    match value {
        Some(value) => sql.bind(Value::Integer(i64::from(value))),
        None => sql.bind_typed(Value::Null, "bigint"),
    };
}

/// A NOT NULL text column of a row, or an error naming it.
fn required_text(row: &DbRow, name: &str) -> Result<String, ServiceError> {
    row.text(name)
        .map(str::to_owned)
        .ok_or_else(|| ServiceError::Backend(format!("a Live TV row lost column `{name}`")))
}

/// A nullable text column of a row.
fn optional_text(row: &DbRow, name: &str) -> Option<String> {
    row.text(name).map(str::to_owned)
}

/// A nullable integer column of a row.
fn optional_i32(row: &DbRow, name: &str) -> Option<i32> {
    row.integer(name)
        .and_then(|value| i32::try_from(value).ok())
}

/// An integer column of a row, `0` when absent (a NOT NULL count column).
fn integer(row: &DbRow, name: &str) -> i32 {
    i32::try_from(row.integer(name).unwrap_or_default()).unwrap_or(i32::MAX)
}

/// A boolean stored as SQLite's `0`/`1` integer (PostgreSQL's `bigint`).
fn flag(row: &DbRow, name: &str) -> bool {
    row.integer(name).is_some_and(|value| value != 0)
}

/// One recording row from the [`RECORDING_SELECT`] projection.
fn recording_from_row(row: &DbRow) -> Result<RecordingRow, ServiceError> {
    Ok(RecordingRow {
        id: required_text(row, "Id")?,
        channel_id: required_text(row, "ChannelId")?,
        timer_id: optional_text(row, "TimerId"),
        series_timer_id: optional_text(row, "SeriesTimerId"),
        name: required_text(row, "Name")?,
        overview: optional_text(row, "Overview"),
        start_date: required_text(row, "StartDate")?,
        end_date: optional_text(row, "EndDate"),
        status: required_text(row, "Status")?,
        path: optional_text(row, "Path"),
        date_created: optional_text(row, "DateCreated"),
        episode_title: optional_text(row, "EpisodeTitle"),
        production_year: optional_i32(row, "ProductionYear"),
        season_number: optional_i32(row, "SeasonNumber"),
        episode_number: optional_i32(row, "EpisodeNumber"),
        program_id: optional_text(row, "ProgramId"),
        external_program_id: optional_text(row, "ExternalProgramId"),
        pre_padding_seconds: integer(row, "PrePaddingSeconds"),
        post_padding_seconds: integer(row, "PostPaddingSeconds"),
        is_movie: flag(row, "IsMovie"),
        is_series: flag(row, "IsSeries"),
        is_news: flag(row, "IsNews"),
        is_kids: flag(row, "IsKids"),
        is_sports: flag(row, "IsSports"),
        is_live: flag(row, "IsLive"),
        is_repeat: flag(row, "IsRepeat"),
        is_premiere: flag(row, "IsPremiere"),
        channel_name: optional_text(row, "ChannelName"),
    })
}

/// Inserts or replaces one timer, storing the whole DTO as JSON so a `GET`
/// round-trips exactly what was posted.
///
/// `is_manual` is `TimerInfo.IsManual` — whether a person asked for this exact
/// recording rather than a series timer scheduling it. It is STICKY-TRUE: an
/// update raises the stored flag but never clears it (`MAX` in the `ON CONFLICT`
/// clause below, PostgreSQL's `GREATEST`). That is exactly what upstream does
/// with the field, because every assignment in `DefaultLiveTvService` writes
/// `true` and none writes `false` — `:178` on a manual cancel, `:227` on
/// reviving a cancelled timer by hand, `:255` on a manual create, `:302` when
/// a series timer adopts an existing timer — and the one read-back (`:745`,
/// `timer.IsManual = existingTimer.IsManual`) copies the stored value forward
/// rather than resetting it. Writing it on INSERT only would silently drop
/// every one of those four, which is what `persist_manual_timer` on an
/// already-stored row means.
///
/// # Errors
///
/// Fails when the write fails, or when the DTO cannot be serialized.
pub async fn upsert_timer(
    db: &Database,
    timer: &TimerInfoDto,
    is_manual: bool,
) -> Result<String, ServiceError> {
    let id = timer.base.id.clone().unwrap_or_default();
    let data = serde_json::to_string(timer).map_err(|e| {
        ServiceError::from(crate::error::LiveTvError::serialize("serialize timer", e))
    })?;
    let mut connection = db.acquire_writer().await.map_err(exec_err)?;
    // SQLite's scalar `MAX(a, b)` is PostgreSQL's `GREATEST(a, b)`.
    let manual = match connection.dialect() {
        DbDialect::Sqlite => {
            r#"MAX("FerrofinLiveTvTimers"."IsManual",excluded."IsManual")"#.to_owned()
        }
        DbDialect::Postgres => {
            r#"GREATEST("FerrofinLiveTvTimers"."IsManual",excluded."IsManual")"#.to_owned()
        }
    };
    let mut sql = Sql::new(format!(
        r#"INSERT INTO "FerrofinLiveTvTimers"
           ("Id","ChannelId","ProgramId","SeriesTimerId","Name","StartDate","EndDate","Status",
            "PrePaddingSeconds","PostPaddingSeconds","Data","IsManual")
           VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)
           ON CONFLICT("Id") DO UPDATE SET
             "ChannelId"=excluded."ChannelId","ProgramId"=excluded."ProgramId",
             "SeriesTimerId"=excluded."SeriesTimerId","Name"=excluded."Name",
             "StartDate"=excluded."StartDate","EndDate"=excluded."EndDate",
             "Status"=excluded."Status","Data"=excluded."Data",
             "IsManual"={manual}"#
    ));
    sql.bind(Value::Text(id.clone()));
    sql.bind(Value::Text(guid_to_db(timer.base.channel_id)));
    bind_text(&mut sql, timer.base.program_id.as_deref());
    bind_text(&mut sql, timer.series_timer_id.as_deref());
    sql.bind(Value::Text(timer.base.name.clone().unwrap_or_default()));
    sql.bind(Value::Text(datetime_to_db(timer.base.start_date)));
    sql.bind(Value::Text(datetime_to_db(timer.base.end_date)));
    sql.bind(Value::Text(status_name(timer.status)));
    sql.bind(Value::Integer(i64::from(timer.base.pre_padding_seconds)));
    sql.bind(Value::Integer(i64::from(timer.base.post_padding_seconds)));
    sql.bind(Value::Text(data));
    sql.bind(Value::Integer(i64::from(i32::from(is_manual))));
    run(&mut connection, &sql).await?;
    Ok(id)
}

/// Whether the timer with this id was created by hand (`TimerInfo.IsManual`).
///
/// A timer that is not there is not manual — upstream reads the flag off a
/// `TimerInfo` it already holds, so the question only arises for a row that
/// exists.
///
/// # Errors
///
/// Fails when the read fails.
pub async fn timer_is_manual(db: &Database, id: &str) -> Result<bool, ServiceError> {
    let mut connection = db.acquire().await.map_err(exec_err)?;
    let mut sql = Sql::new(r#"SELECT "IsManual" FROM "FerrofinLiveTvTimers" WHERE "Id" = ?1"#);
    sql.bind(Value::Text(id.to_owned()));
    let rows = read(&mut connection, &sql).await?;
    Ok(rows
        .first()
        .and_then(|row| row.integer("IsManual"))
        .is_some_and(|flag| flag != 0))
}

/// One stored series timer's row: the published DTO JSON, unparsed, the
/// external id it was derived from, and the listings series id the fan-out
/// queries with. The caller parses the JSON, so a row that does not parse is
/// reported where the manager keeps its record of them.
///
/// # Errors
///
/// Fails when the read fails.
pub async fn series_timer_row(
    db: &Database,
    id: &str,
) -> Result<Option<(String, String, Option<String>)>, ServiceError> {
    let mut connection = db.acquire().await.map_err(exec_err)?;
    let mut sql = Sql::new(
        r#"SELECT "Data","ExternalId","SeriesId" FROM "FerrofinLiveTvSeriesTimers"
           WHERE "Id" = ?1"#,
    );
    sql.bind(Value::Text(id.to_owned()));
    let rows = read(&mut connection, &sql).await?;
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    Ok(Some((
        required_text(row, "Data")?,
        required_text(row, "ExternalId")?,
        optional_text(row, "SeriesId"),
    )))
}

/// Every stored series timer as `(Id, Data, SeriesId)`: its id, the published
/// DTO JSON, unparsed (as [`series_timer_row`] leaves it), and the listings
/// series id its artwork is found by.
///
/// # Errors
///
/// Fails when the read fails.
pub async fn series_timer_rows(
    db: &Database,
) -> Result<Vec<(String, String, Option<String>)>, ServiceError> {
    let mut connection = db.acquire().await.map_err(exec_err)?;
    let rows = read(
        &mut connection,
        &Sql::new(r#"SELECT "Id","Data","SeriesId" FROM "FerrofinLiveTvSeriesTimers""#),
    )
    .await?;
    rows.iter()
        .map(|row| {
            Ok((
                required_text(row, "Id")?,
                required_text(row, "Data")?,
                optional_text(row, "SeriesId"),
            ))
        })
        .collect()
}

/// Every stored series timer with a listings series id, as `(Id, Name,
/// SeriesId)` from the promoted columns, in stored order: all that a guide
/// page's series-timer link needs, with no DTO JSON parsed.
///
/// # Errors
///
/// Fails when the read fails.
pub async fn series_timer_series_ids(
    db: &Database,
) -> Result<Vec<(String, String, String)>, ServiceError> {
    let mut connection = db.acquire().await.map_err(exec_err)?;
    let order = row_order(connection.dialect(), r#""Id""#);
    let sql = Sql::new(format!(
        r#"SELECT "Id","Name","SeriesId" FROM "FerrofinLiveTvSeriesTimers"
           WHERE "SeriesId" IS NOT NULL ORDER BY {order}"#
    ));
    let rows = read(&mut connection, &sql).await?;
    rows.iter()
        .map(|row| {
            Ok((
                required_text(row, "Id")?,
                required_text(row, "Name")?,
                required_text(row, "SeriesId")?,
            ))
        })
        .collect()
}

/// Inserts or replaces one series timer, DTO and identity columns together.
///
/// # Errors
///
/// Fails when the write fails, or when the DTO cannot be serialized.
pub async fn upsert_series_timer(
    db: &Database,
    timer: &SeriesTimerInfoDto,
    external_id: &str,
    series_id: Option<&str>,
) -> Result<(), ServiceError> {
    let data = serde_json::to_string(timer).map_err(|e| {
        ServiceError::from(crate::error::LiveTvError::serialize("serialize timer", e))
    })?;
    let mut connection = db.acquire_writer().await.map_err(exec_err)?;
    let mut sql = Sql::new(
        r#"INSERT INTO "FerrofinLiveTvSeriesTimers"
           ("Id","ChannelId","ProgramId","Name","Data","ExternalId","SeriesId")
           VALUES (?1,?2,?3,?4,?5,?6,?7)
           ON CONFLICT("Id") DO UPDATE SET
             "ChannelId"=excluded."ChannelId","ProgramId"=excluded."ProgramId",
             "Name"=excluded."Name","Data"=excluded."Data",
             "ExternalId"=excluded."ExternalId","SeriesId"=excluded."SeriesId""#,
    );
    sql.bind(Value::Text(timer.base.id.clone().unwrap_or_default()));
    sql.bind(Value::Text(guid_to_db(timer.base.channel_id)));
    bind_text(&mut sql, timer.base.program_id.as_deref());
    sql.bind(Value::Text(timer.base.name.clone().unwrap_or_default()));
    sql.bind(Value::Text(data));
    sql.bind(Value::Text(external_id.to_owned()));
    bind_text(&mut sql, series_id);
    run(&mut connection, &sql).await?;
    Ok(())
}

/// The ids of every timer a series timer scheduled.
///
/// # Errors
///
/// Fails when the read fails.
pub async fn timer_ids_for_series(
    db: &Database,
    series_timer_id: &str,
) -> Result<Vec<String>, ServiceError> {
    let mut connection = db.acquire().await.map_err(exec_err)?;
    let mut sql = Sql::new(r#"SELECT "Id" FROM "FerrofinLiveTvTimers" WHERE "SeriesTimerId" = ?1"#);
    sql.bind(Value::Text(series_timer_id.to_owned()));
    Ok(read(&mut connection, &sql)
        .await?
        .iter()
        .filter_map(|row| row.text("Id").map(str::to_owned))
        .collect())
}

/// The `(Id, Data)` rows of the timers a series timer scheduled on this
/// channel at this start that have not `Completed`, unparsed, in stored
/// order.
///
/// # Errors
///
/// Fails when the read fails.
pub async fn series_timers_at(
    db: &Database,
    series_timer_id: &str,
    channel_id: Uuid,
    start: DateTime<Utc>,
) -> Result<Vec<(String, String)>, ServiceError> {
    let mut connection = db.acquire().await.map_err(exec_err)?;
    let order = row_order(connection.dialect(), r#""Id""#);
    let mut sql = Sql::new(format!(
        r#"SELECT "Id","Data" FROM "FerrofinLiveTvTimers"
           WHERE "SeriesTimerId" = ?1 AND "ChannelId" = ?2 AND "StartDate" = ?3
             AND "Status" <> 'Completed'
           ORDER BY {order}"#
    ));
    sql.bind(Value::Text(series_timer_id.to_owned()));
    sql.bind(Value::Text(guid_to_db(channel_id)));
    sql.bind(Value::Text(datetime_to_db(start)));
    rows_to_pairs(&read(&mut connection, &sql).await?)
}

/// Moves the stored timer `old_id` to `timer`'s id, with `timer` as its DTO.
/// Its other columns, `IsManual` among them, stay as they are.
///
/// # Errors
///
/// Fails when the write fails (a row already holding the new id, say), or
/// when the DTO cannot be serialized.
pub async fn rekey_timer(
    db: &Database,
    old_id: &str,
    timer: &TimerInfoDto,
) -> Result<(), ServiceError> {
    let data = serde_json::to_string(timer).map_err(|e| {
        ServiceError::from(crate::error::LiveTvError::serialize("serialize timer", e))
    })?;
    let mut connection = db.acquire_writer().await.map_err(exec_err)?;
    let mut sql =
        Sql::new(r#"UPDATE "FerrofinLiveTvTimers" SET "Id" = ?1, "Data" = ?2 WHERE "Id" = ?3"#);
    sql.bind(Value::Text(timer.base.id.clone().unwrap_or_default()));
    sql.bind(Value::Text(data));
    sql.bind(Value::Text(old_id.to_owned()));
    run(&mut connection, &sql).await?;
    Ok(())
}

/// The `(Id, Data)` rows of the stored timers whose `ProgramId` or
/// `ExternalProgramId` names this programme, unparsed, in stored order.
///
/// Port of `TimerManager.GetTimerByProgramId` (the first match), widened to
/// accept either spelling of the programme id, because the two travel together
/// on the DTO. Every match is returned so the caller can skip, and report, a
/// row that does not parse and take the next, as upstream's list never holds
/// one.
///
/// # Errors
///
/// Fails when the read fails.
pub async fn timers_for_program(
    db: &Database,
    program_id: &str,
    external_program_id: Option<&str>,
) -> Result<Vec<(String, String)>, ServiceError> {
    let mut connection = db.acquire().await.map_err(exec_err)?;
    let dialect = connection.dialect();
    // SQLite's `COLLATE NOCASE` folds A-Z only; `nocase` spells the same on
    // PostgreSQL (ASCII `translate`). Both sides are folded: on SQLite the
    // collation applies to the comparison anyway, while PostgreSQL folds only
    // what the expression names.
    let program = nocase(r#""ProgramId""#, dialect);
    let first = nocase("?1", dialect);
    let second = nocase("?2", dialect);
    let order = row_order(dialect, r#""StartDate","Id""#);
    let mut sql = Sql::new(format!(
        r#"SELECT "Id","Data" FROM "FerrofinLiveTvTimers"
           WHERE "ProgramId" IS NOT NULL
             AND ({program} = {first} OR {program} = {second})
           ORDER BY {order}"#
    ));
    sql.bind(Value::Text(program_id.to_owned()));
    sql.bind(Value::Text(
        external_program_id.unwrap_or(program_id).to_owned(),
    ));
    rows_to_pairs(&read(&mut connection, &sql).await?)
}

/// The `(Id, Data)` rows of the timers that are not `Completed` and whose
/// `ProgramId` is one of `program_ids` (ignoring ASCII case), unparsed, in
/// `StartDate` order (ties in insertion order, as upstream's stable `OrderBy`
/// over `timers.json`).
///
/// The slice of `GetTimersAsync` a programme page's `AddRecordingInfo` can
/// match, read with the promoted columns so the rest of the table (every
/// completed recording's timer, every other programme's) is never parsed.
///
/// # Errors
///
/// Fails when the read fails, or when the ids cannot be serialized.
pub async fn scheduled_timers_for_programs(
    db: &Database,
    program_ids: &[String],
) -> Result<Vec<(String, String)>, ServiceError> {
    let ids = serde_json::to_string(program_ids).map_err(|e| {
        ServiceError::from(crate::error::LiveTvError::serialize(
            "serialize program ids",
            e,
        ))
    })?;
    let mut connection = db.acquire().await.map_err(exec_err)?;
    let dialect = connection.dialect();
    let order = row_order(dialect, r#""Id""#);
    // One JSON-array bind, not one per id: a guide page has no row limit.
    let mut sql = Sql::new(format!(
        r#"SELECT "Id","Data" FROM "FerrofinLiveTvTimers"
           WHERE "Status" <> 'Completed'
             AND {} IN (SELECT {} FROM {})
           ORDER BY "StartDate", {order}"#,
        nocase(r#""ProgramId""#, dialect),
        nocase("value", dialect),
        json_array_each("?1", dialect),
    ));
    sql.bind(Value::Text(ids));
    rows_to_pairs(&read(&mut connection, &sql).await?)
}

/// The `(Id, Data)` pairs of a timer row read.
fn rows_to_pairs(rows: &[DbRow]) -> Result<Vec<(String, String)>, ServiceError> {
    rows.iter()
        .map(|row| Ok((required_text(row, "Id")?, required_text(row, "Data")?)))
        .collect()
}

/// Inserts the row a capture is about to fill.
///
/// # Errors
///
/// Fails when the write fails.
#[allow(clippy::too_many_arguments)] // one argument per stored recording column
pub async fn insert_recording(
    db: &Database,
    recording_id: Uuid,
    timer: &crate::dvr::TimerRecordingInfo,
    path: &std::path::Path,
    created: DateTime<Utc>,
) -> Result<(), ServiceError> {
    let mut connection = db.acquire_writer().await.map_err(exec_err)?;
    let mut sql = Sql::new(
        r#"INSERT INTO "FerrofinLiveTvRecordings"
           ("Id","ChannelId","TimerId","SeriesTimerId","Name","Overview","StartDate","EndDate",
            "Status","Path","DateCreated","EpisodeTitle","ProductionYear","SeasonNumber",
            "EpisodeNumber","ProgramId","ExternalProgramId","PrePaddingSeconds",
            "PostPaddingSeconds","IsMovie","IsSeries","IsNews","IsKids","IsSports","IsLive",
            "IsRepeat","IsPremiere")
           VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,
                   ?22,?23,?24,?25,?26,?27)"#,
    );
    sql.bind(Value::Text(guid_to_db(recording_id)));
    sql.bind(Value::Text(guid_to_db(timer.channel_id)));
    sql.bind(Value::Text(timer.id.clone()));
    bind_text(&mut sql, timer.series_timer_id.as_deref());
    sql.bind(Value::Text(timer.name.clone()));
    bind_text(&mut sql, timer.overview.as_deref());
    sql.bind(Value::Text(datetime_to_db(timer.start_date)));
    sql.bind(Value::Text(datetime_to_db(timer.end_date)));
    sql.bind(Value::Text(status_name(RecordingStatus::InProgress)));
    sql.bind(Value::Text(path.display().to_string()));
    sql.bind(Value::Text(datetime_to_db(created)));
    bind_text(&mut sql, timer.episode_title.as_deref());
    bind_int(&mut sql, timer.production_year);
    bind_int(&mut sql, timer.season_number);
    bind_int(&mut sql, timer.episode_number);
    bind_text(&mut sql, timer.program_id.as_deref());
    bind_text(&mut sql, timer.external_program_id.as_deref());
    sql.bind(Value::Integer(i64::from(timer.pre_padding_seconds)));
    sql.bind(Value::Integer(i64::from(timer.post_padding_seconds)));
    for value in [
        timer.is_movie,
        timer.is_program_series,
        timer.is_news,
        timer.is_kids,
        timer.is_sports,
        timer.is_live,
        timer.is_repeat,
        timer.is_premiere,
    ] {
        sql.bind(Value::Integer(i64::from(i32::from(value))));
    }
    run(&mut connection, &sql).await?;
    Ok(())
}

/// Moves a recording to its final status, recording where the file ended up.
///
/// # Errors
///
/// Fails when the write fails.
pub async fn finish_recording(
    db: &Database,
    recording_id: Uuid,
    status: RecordingStatus,
    path: Option<&str>,
) -> Result<(), ServiceError> {
    let mut connection = db.acquire_writer().await.map_err(exec_err)?;
    let mut sql = Sql::new(
        r#"UPDATE "FerrofinLiveTvRecordings" SET "Status" = ?2, "Path" = ?3 WHERE "Id" = ?1"#,
    );
    sql.bind(Value::Text(guid_to_db(recording_id)));
    sql.bind(Value::Text(status_name(status)));
    bind_text(&mut sql, path);
    run(&mut connection, &sql).await?;
    Ok(())
}

/// Deletes one recording row.
///
/// # Errors
///
/// Fails when the write fails.
pub async fn delete_recording(db: &Database, recording_id: Uuid) -> Result<(), ServiceError> {
    let mut connection = db.acquire_writer().await.map_err(exec_err)?;
    let mut sql = Sql::new(r#"DELETE FROM "FerrofinLiveTvRecordings" WHERE "Id" = ?1"#);
    sql.bind(Value::Text(guid_to_db(recording_id)));
    run(&mut connection, &sql).await?;
    Ok(())
}

/// Deletes every recording row of the timer `timer_id`.
///
/// # Errors
///
/// Fails when the write fails.
pub async fn delete_timer_recordings(db: &Database, timer_id: &str) -> Result<(), ServiceError> {
    let mut connection = db.acquire_writer().await.map_err(exec_err)?;
    let mut sql = Sql::new(r#"DELETE FROM "FerrofinLiveTvRecordings" WHERE "TimerId" = ?1"#);
    sql.bind(Value::Text(timer_id.to_owned()));
    run(&mut connection, &sql).await?;
    Ok(())
}

/// Deletes the finished recordings whose file is `path` or under it. A capture
/// in progress keeps its row, and a blank or root `path` names nothing: it
/// would otherwise match every recording.
///
/// # Errors
///
/// Fails when the write fails.
pub async fn delete_recordings_at(db: &Database, path: &str) -> Result<(), ServiceError> {
    let path = path.trim_end_matches('/');
    if path.trim().is_empty() {
        return Ok(());
    }
    let mut connection = db.acquire_writer().await.map_err(exec_err)?;
    let mut sql = Sql::new(
        r#"DELETE FROM "FerrofinLiveTvRecordings"
           WHERE "Status" <> 'InProgress'
             AND ("Path" = ?1 OR substr("Path", 1, length(?2)) = ?2)"#,
    );
    sql.bind(Value::Text(path.to_owned()));
    sql.bind(Value::Text(format!("{path}/")));
    run(&mut connection, &sql).await?;
    Ok(())
}

/// One recording by id, or `None` when unknown.
///
/// # Errors
///
/// Fails when the read fails.
pub async fn recording_row(
    db: &Database,
    recording_id: Uuid,
) -> Result<Option<RecordingRow>, ServiceError> {
    let mut connection = db.acquire().await.map_err(exec_err)?;
    let mut sql = Sql::new(RECORDING_SELECT);
    sql.push(r#" WHERE r."Id" = ?1"#);
    sql.bind(Value::Text(guid_to_db(recording_id)));
    let rows = read(&mut connection, &sql).await?;
    rows.first().map(recording_from_row).transpose()
}

/// The recordings a query selects, newest capture first.
///
/// Port of the filters `LiveTvManager.GetRecordingsAsync` applies:
/// in-progress/status, channel, series timer and the programme kind flags.
///
/// # Errors
///
/// Fails when the read fails.
pub async fn recording_rows(
    db: &Database,
    query: &RecordingQuery,
) -> Result<Vec<RecordingRow>, ServiceError> {
    let mut connection = db.acquire().await.map_err(exec_err)?;
    let mut sql = Sql::new(RECORDING_SELECT);
    let mut first = true;
    let mut separator = |sql: &mut Sql| {
        sql.push(if first { " WHERE " } else { " AND " });
        first = false;
    };

    if let Some(in_progress) = query.is_in_progress {
        separator(&mut sql);
        sql.push(if in_progress {
            r#"r."Status" = 'InProgress'"#
        } else {
            r#"r."Status" <> 'InProgress'"#
        });
    }
    if let Some(status) = query.status {
        separator(&mut sql);
        sql.push(r#"r."Status" = ?"#);
        sql.bind(Value::Text(status_name(status)));
    }
    if let Some(channel_id) = query
        .channel_id
        .as_deref()
        .map(str::trim)
        .filter(|c| !c.is_empty())
        .and_then(|c| Uuid::parse_str(c).ok())
    {
        separator(&mut sql);
        sql.push(r#"r."ChannelId" = ?"#);
        sql.bind(Value::Text(guid_to_db(channel_id)));
    }
    if let Some(series_timer_id) = query
        .series_timer_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        separator(&mut sql);
        sql.push(r#"r."SeriesTimerId" = ?"#);
        sql.bind(Value::Text(series_timer_id.to_owned()));
    }
    for (wanted, column) in [
        (query.is_movie, r#"r."IsMovie""#),
        (query.is_series, r#"r."IsSeries""#),
        (query.is_news, r#"r."IsNews""#),
        (query.is_kids, r#"r."IsKids""#),
        (query.is_sports, r#"r."IsSports""#),
    ] {
        if let Some(wanted) = wanted {
            separator(&mut sql);
            sql.push(column).push(" = ?");
            sql.bind(Value::Integer(i64::from(i32::from(wanted))));
        }
    }

    // Newest first: a client polling a running capture wants it at the top.
    sql.push(r#" ORDER BY COALESCE(r."DateCreated", r."StartDate") DESC, r."Name""#);
    read(&mut connection, &sql)
        .await?
        .iter()
        .map(recording_from_row)
        .collect()
}

/// The `RecordingStatus` name a row stores.
///
/// Port of `RecordingStatus.ToString()`, which is what the wire and the column
/// both carry.
#[must_use]
pub fn status_name(status: RecordingStatus) -> String {
    status.json_name().into_owned()
}

/// Fault-injection helpers for the manager's timer tests (they live here so
/// the raw SQL stays inside the repository boundary).
#[cfg(test)]
#[allow(clippy::missing_errors_doc)] // test helpers; every error is "the write failed"
pub mod test_support {
    use super::{Database, Sql, Value, exec_err, run};
    use ferrofin_traits::error::ServiceError;

    /// Hides (or restores) the timers table by renaming it, so a timer read
    /// fails with the pool still open.
    pub async fn set_timers_table_hidden(db: &Database, hidden: bool) -> Result<(), ServiceError> {
        let sql = if hidden {
            r#"ALTER TABLE "FerrofinLiveTvTimers" RENAME TO "HiddenTimers""#
        } else {
            r#"ALTER TABLE "HiddenTimers" RENAME TO "FerrofinLiveTvTimers""#
        };
        let mut connection = db.acquire_writer().await.map_err(exec_err)?;
        run(&mut connection, &Sql::new(sql)).await?;
        Ok(())
    }

    /// Overwrites a stored timer's `Data` with JSON that no longer parses.
    pub async fn corrupt_timer_data(db: &Database, id: &str) -> Result<(), ServiceError> {
        let mut connection = db.acquire_writer().await.map_err(exec_err)?;
        let mut sql = Sql::new(r#"UPDATE "FerrofinLiveTvTimers" SET "Data" = '{' WHERE "Id" = ?1"#);
        sql.bind(Value::Text(id.to_owned()));
        run(&mut connection, &sql).await?;
        Ok(())
    }

    /// Overwrites a stored series timer's `Data` with JSON that no longer parses.
    pub async fn corrupt_series_timer_data(db: &Database, id: &str) -> Result<(), ServiceError> {
        let mut connection = db.acquire_writer().await.map_err(exec_err)?;
        let mut sql =
            Sql::new(r#"UPDATE "FerrofinLiveTvSeriesTimers" SET "Data" = '{' WHERE "Id" = ?1"#);
        sql.bind(Value::Text(id.to_owned()));
        run(&mut connection, &sql).await?;
        Ok(())
    }
}
