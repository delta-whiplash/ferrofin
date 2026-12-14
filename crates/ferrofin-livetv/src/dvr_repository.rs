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
#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use chrono::TimeZone as _;
    use ferrofin_model::live_tv::BaseTimerInfoDto;

    use super::*;

    /// Names each PostgreSQL schema of this process apart.
    static NEXT_SCHEMA: AtomicU64 = AtomicU64::new(0);

    /// A PostgreSQL database for one test, with its schema name to clean up.
    struct PostgresTest {
        db: Database,
        schema: String,
        url: String,
    }

    impl PostgresTest {
        /// Opens a PostgreSQL database whose schema is the translation of the
        /// SQLite chain, or `None` without `FERROFIN_TEST_DATABASE_URL`.
        async fn new() -> Option<Self> {
            use sqlx::{AssertSqlSafe, Connection as _};

            let url = std::env::var("FERROFIN_TEST_DATABASE_URL").ok()?;
            let schema = format!(
                "livetv_{}_{}",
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
                sqlx::query(AssertSqlSafe(statement))
                    .execute(&mut admin)
                    .await
                    .expect("admin statement");
            }
            let db = Database::connect_postgres_in_schema(&url, &schema)
                .await
                .expect("postgres database");
            let sqlite = Database::connect_in_memory().await.expect("sqlite");
            sqlite.run_migrations().await.expect("migrate");
            let model = ferrofin_db::pg_schema::read_sqlite(sqlite.pool())
                .await
                .expect("read schema");
            let mut connection = db.acquire().await.expect("acquire");
            for statement in ferrofin_db::pg_schema::translate(&model) {
                connection
                    .execute(&Sql::new(statement))
                    .await
                    .expect("apply schema");
            }
            Some(Self { db, schema, url })
        }

        /// Drops the schema.
        async fn cleanup(self) {
            use sqlx::{AssertSqlSafe, Connection as _};
            drop(self.db);
            let Ok(mut admin) = sqlx::PgConnection::connect(&self.url).await else {
                return;
            };
            sqlx::query(AssertSqlSafe(format!(
                "DROP SCHEMA \"{}\" CASCADE",
                self.schema
            )))
            .execute(&mut admin)
            .await
            .ok();
        }
    }

    /// A migrated SQLite database.
    async fn sqlite() -> Database {
        let db = Database::connect_in_memory().await.expect("sqlite");
        db.run_migrations().await.expect("migrate");
        db
    }

    /// An instant on a fixed day, so both backends store the same text.
    fn at(hour: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 1, 2, hour, 0, 0)
            .single()
            .expect("a valid instant")
    }

    /// A timer DTO with the fields the repository promotes.
    fn timer(id: &str, program: Option<&str>, start: DateTime<Utc>) -> TimerInfoDto {
        TimerInfoDto {
            base: BaseTimerInfoDto {
                id: Some(id.to_owned()),
                channel_id: Uuid::from_u128(7),
                program_id: program.map(str::to_owned),
                name: Some(format!("name-{id}")),
                start_date: start,
                end_date: start + chrono::Duration::hours(1),
                pre_padding_seconds: 5,
                post_padding_seconds: 6,
                ..BaseTimerInfoDto::default()
            },
            ..TimerInfoDto::default()
        }
    }

    /// A series timer DTO.
    fn series(id: &str) -> SeriesTimerInfoDto {
        SeriesTimerInfoDto {
            base: BaseTimerInfoDto {
                id: Some(id.to_owned()),
                channel_id: Uuid::from_u128(7),
                program_id: Some(format!("program-{id}")),
                name: Some(format!("series-{id}")),
                ..BaseTimerInfoDto::default()
            },
            ..SeriesTimerInfoDto::default()
        }
    }

    /// One labelled observation, so the two backends can be compared.
    fn note(out: &mut Vec<String>, label: &str, value: impl std::fmt::Debug) {
        out.push(format!("{label}: {value:?}"));
    }

    /// Runs the ported functions against `db` and returns what each answered,
    /// one labelled line each, so the two backends can be compared.
    #[allow(clippy::too_many_lines)] // one linear scenario over the repository
    async fn exercise(db: &Database) -> Vec<String> {
        use ferrofin_traits::stubs::LiveTvManager as _;

        let mut out = Vec::new();

        // --- timers ---------------------------------------------------------
        upsert_timer(db, &timer("timer-1", Some("Program-A"), at(1)), false)
            .await
            .expect("timer 1");
        // The manual flag is sticky-true across updates.
        upsert_timer(db, &timer("timer-1", Some("Program-A"), at(1)), true)
            .await
            .expect("timer 1 manual");
        upsert_timer(db, &timer("timer-1", Some("Program-A"), at(1)), false)
            .await
            .expect("timer 1 again");
        note(
            &mut out,
            "manual",
            timer_is_manual(db, "timer-1").await.expect("manual"),
        );
        note(
            &mut out,
            "not-manual",
            timer_is_manual(db, "timer-absent").await.expect("absent"),
        );

        // A second timer on another channel, scheduled by a series timer.
        let mut second = timer("timer-2", Some("program-b"), at(2));
        second.base.channel_id = Uuid::from_u128(8);
        second.series_timer_id = Some("series-1".to_owned());
        upsert_timer(db, &second, false).await.expect("timer 2");
        // A third at the first one's start, also from the series timer.
        let mut third = timer("timer-3", Some("program-c"), at(1));
        third.series_timer_id = Some("series-1".to_owned());
        upsert_timer(db, &third, false).await.expect("timer 3");

        // Re-keying moves the row and its DTO, keeping the other columns.
        rekey_timer(db, "timer-2", &timer("timer-2b", Some("program-b"), at(2)))
            .await
            .expect("rekey");
        let mut ids = timer_ids_for_series(db, "series-1")
            .await
            .expect("series timers");
        ids.sort();
        note(&mut out, "series timer ids", ids);

        let mut at_start = series_timers_at(db, "series-1", Uuid::from_u128(7), at(1))
            .await
            .expect("at");
        at_start.sort();
        note(&mut out, "series at", at_start);

        // `timers_for_program` folds ASCII case, on either spelling.
        let mut by_program = timers_for_program(db, "PROGRAM-A", Some("external-a"))
            .await
            .expect("program");
        by_program.sort();
        note(&mut out, "by program", by_program);
        let mut by_external = timers_for_program(db, "nothing", Some("PROGRAM-B"))
            .await
            .expect("external");
        by_external.sort();
        note(&mut out, "by external", by_external);

        // `scheduled_timers_for_programs` expands the JSON array bind and
        // keeps StartDate order first.
        let mut scheduled =
            scheduled_timers_for_programs(db, &["PROGRAM-A".to_owned(), "program-b".to_owned()])
                .await
                .expect("scheduled");
        note(
            &mut out,
            "scheduled first",
            scheduled.first().map(|(id, _)| id.clone()),
        );
        scheduled.sort();
        note(&mut out, "scheduled", scheduled);

        // A completed timer leaves the scheduled list.
        let mut completed = timer("timer-4", Some("program-a"), at(3));
        completed.status = RecordingStatus::Completed;
        upsert_timer(db, &completed, false).await.expect("timer 4");
        note(
            &mut out,
            "scheduled after completion",
            scheduled_timers_for_programs(db, &["program-a".to_owned()])
                .await
                .expect("scheduled again"),
        );

        // --- series timers --------------------------------------------------
        upsert_series_timer(db, &series("series-1"), "external-1", Some("listing-1"))
            .await
            .expect("series 1");
        note(
            &mut out,
            "series row",
            series_timer_row(db, "series-1").await.expect("row"),
        );
        note(
            &mut out,
            "series absent",
            series_timer_row(db, "series-x").await.expect("absent"),
        );
        let mut all = series_timer_rows(db).await.expect("rows");
        all.sort();
        note(&mut out, "series rows", all);
        let mut listed = series_timer_series_ids(db).await.expect("ids");
        listed.sort();
        note(&mut out, "series ids", listed);
        // An update without a series id drops it from that list.
        upsert_series_timer(db, &series("series-1"), "external-1", None)
            .await
            .expect("series 1 again");
        note(
            &mut out,
            "series ids after",
            series_timer_series_ids(db).await.expect("ids again"),
        );

        // --- recordings -----------------------------------------------------
        // A channel row, so the recording read's join finds a name.
        let channel = Uuid::from_u128(7);
        let mut channel_insert = Sql::new(
            r#"INSERT INTO "FerrofinLiveTvChannels"
               ("Id","TunerHostId","Name","StreamUrl") VALUES (?, ?, ?, ?)"#,
        );
        channel_insert
            .bind(Value::Text(guid_to_db(channel)))
            .bind(Value::Text("tuner-1".to_owned()))
            .bind(Value::Text("Channel Seven".to_owned()))
            .bind(Value::Text("http://tuner/7".to_owned()));
        let mut connection = db.acquire_writer().await.expect("writer");
        connection.execute(&channel_insert).await.expect("channel");
        connection
            .execute(&Sql::new(r#"DELETE FROM "FerrofinLiveTvRecordings""#))
            .await
            .expect("clear recordings");
        drop(connection);

        let recording = Uuid::from_u128(0xabc);
        let mut info = crate::dvr::TimerRecordingInfo::from_timer(&timer("timer-1", None, at(1)));
        info.is_movie = true;
        info.overview = Some("A film".to_owned());
        info.production_year = Some(1999);
        info.season_number = Some(2);
        info.episode_number = Some(3);
        insert_recording(
            db,
            recording,
            &info,
            std::path::Path::new("/media/shows/a.ts"),
            at(4),
        )
        .await
        .expect("recording");
        let row = recording_row(db, recording)
            .await
            .expect("row")
            .expect("some");
        note(
            &mut out,
            "recording",
            (
                row.id.clone(),
                row.name.clone(),
                row.status.clone(),
                row.channel_name.clone(),
                row.production_year,
                row.season_number,
                row.episode_number,
                row.is_movie,
            ),
        );
        note(
            &mut out,
            "recording absent",
            recording_row(db, Uuid::from_u128(0))
                .await
                .expect("absent")
                .is_some(),
        );
        let ids = |rows: Vec<RecordingRow>| {
            let mut ids: Vec<String> = rows.into_iter().map(|row| row.id).collect();
            ids.sort();
            ids
        };
        note(
            &mut out,
            "in progress",
            ids(recording_rows(
                db,
                &RecordingQuery {
                    is_in_progress: Some(true),
                    ..RecordingQuery::default()
                },
            )
            .await
            .expect("in progress")),
        );
        note(
            &mut out,
            "completed",
            ids(recording_rows(
                db,
                &RecordingQuery {
                    is_in_progress: Some(false),
                    ..RecordingQuery::default()
                },
            )
            .await
            .expect("completed")),
        );
        note(
            &mut out,
            "by status",
            ids(recording_rows(
                db,
                &RecordingQuery {
                    status: Some(RecordingStatus::InProgress),
                    ..RecordingQuery::default()
                },
            )
            .await
            .expect("status")),
        );
        note(
            &mut out,
            "by channel",
            ids(recording_rows(
                db,
                &RecordingQuery {
                    channel_id: Some(channel.to_string()),
                    ..RecordingQuery::default()
                },
            )
            .await
            .expect("channel")),
        );
        note(
            &mut out,
            "by series timer",
            ids(recording_rows(
                db,
                &RecordingQuery {
                    series_timer_id: Some("series-1".to_owned()),
                    ..RecordingQuery::default()
                },
            )
            .await
            .expect("series")),
        );
        note(
            &mut out,
            "by movie",
            ids(recording_rows(
                db,
                &RecordingQuery {
                    is_movie: Some(true),
                    ..RecordingQuery::default()
                },
            )
            .await
            .expect("movie")),
        );
        note(
            &mut out,
            "by kids",
            ids(recording_rows(
                db,
                &RecordingQuery {
                    is_kids: Some(true),
                    ..RecordingQuery::default()
                },
            )
            .await
            .expect("kids")),
        );

        // A second recording, then the ordered list (newest capture first).
        let second_recording = Uuid::from_u128(0xabd);
        let mut later =
            crate::dvr::TimerRecordingInfo::from_timer(&timer("timer-3", Some("program-c"), at(2)));
        later.is_program_series = true;
        insert_recording(
            db,
            second_recording,
            &later,
            std::path::Path::new("/media/shows/b.ts"),
            at(5),
        )
        .await
        .expect("second recording");
        note(
            &mut out,
            "newest first",
            recording_rows(db, &RecordingQuery::default())
                .await
                .expect("all")
                .iter()
                .map(|row| row.id.clone())
                .collect::<Vec<_>>(),
        );

        // Finishing one moves it out of progress and stores its path.
        finish_recording(
            db,
            recording,
            RecordingStatus::Completed,
            Some("/media/shows/a.ts"),
        )
        .await
        .expect("finish");
        let finished = recording_row(db, recording)
            .await
            .expect("finished")
            .expect("some");
        note(
            &mut out,
            "finished",
            (finished.status.clone(), finished.path.clone()),
        );

        // Deleting by path takes the finished one and leaves the capture.
        delete_recordings_at(db, "/media/shows/a.ts/")
            .await
            .expect("delete at");
        note(
            &mut out,
            "left after path delete",
            ids(recording_rows(db, &RecordingQuery::default())
                .await
                .expect("left")),
        );
        delete_timer_recordings(db, "timer-3")
            .await
            .expect("delete timer recordings");
        note(
            &mut out,
            "left after timer delete",
            recording_rows(db, &RecordingQuery::default())
                .await
                .expect("left again")
                .len(),
        );
        insert_recording(db, recording, &info, std::path::Path::new("/x"), at(6))
            .await
            .expect("re-insert");
        delete_recording(db, recording).await.expect("delete");
        note(
            &mut out,
            "left after id delete",
            recording_rows(db, &RecordingQuery::default())
                .await
                .expect("empty")
                .len(),
        );

        // --- tuner recount ---------------------------------------------------
        note(
            &mut out,
            "tuner hosts before",
            crate::guide_repository::tuner_hosts_exist(db)
                .await
                .expect("tuner hosts"),
        );
        let mut tuner = Sql::new(
            r#"INSERT INTO "FerrofinLiveTvTunerHosts" ("Id","Url","Type","Data")
               VALUES (?, ?, ?, ?)"#,
        );
        tuner
            .bind(Value::Text("tuner-1".to_owned()))
            .bind(Value::Text("http://tuner".to_owned()))
            .bind(Value::Text("m3u".to_owned()))
            .bind(Value::Text("{}".to_owned()));
        let mut connection = db.acquire_writer().await.expect("writer");
        connection.execute(&tuner).await.expect("tuner");
        drop(connection);
        note(
            &mut out,
            "tuner hosts after",
            crate::guide_repository::tuner_hosts_exist(db)
                .await
                .expect("tuner hosts again"),
        );
        // The manager's stored-row readers over the same rows (the boot path's
        // tuner flag seed, timer list and single-timer read).
        let manager = crate::FerrofinLiveTvManager::new(
            db.clone(),
            std::sync::Arc::new(crate::ReqwestFetcher::new()),
            "srv".to_owned(),
            std::path::PathBuf::from("/tmp/ferrofin-livetv-tests"),
        );
        note(
            &mut out,
            "manager tuner hosts",
            manager.get_tuner_hosts().await.expect("tuner hosts").len(),
        );
        let mut manager_timers: Vec<String> = manager
            .get_timers()
            .await
            .expect("timers")
            .iter()
            .filter_map(|timer| timer.base.id.clone())
            .collect();
        manager_timers.sort();
        note(&mut out, "manager timers", manager_timers);
        note(
            &mut out,
            "manager timer",
            manager
                .get_timer("timer-1")
                .await
                .expect("timer")
                .and_then(|timer| timer.base.name),
        );

        // --- fault injection -------------------------------------------------
        // A corrupted stored row is still returned unparsed by the readers.
        upsert_series_timer(db, &series("series-2"), "external-2", Some("listing-2"))
            .await
            .expect("series 2");
        test_support::corrupt_series_timer_data(db, "series-2")
            .await
            .expect("corrupt series");
        test_support::corrupt_timer_data(db, "timer-3")
            .await
            .expect("corrupt timer");
        note(
            &mut out,
            "corrupt series",
            series_timer_row(db, "series-2").await.expect("row"),
        );
        note(
            &mut out,
            "corrupt timer",
            series_timers_at(db, "series-1", channel, at(1))
                .await
                .expect("at again"),
        );
        // Hiding the table makes a timer read fail; then it is restored.
        test_support::set_timers_table_hidden(db, true)
            .await
            .expect("hide");
        note(
            &mut out,
            "hidden is an error",
            timer_is_manual(db, "timer-1").await.is_err(),
        );
        test_support::set_timers_table_hidden(db, false)
            .await
            .expect("restore");
        note(
            &mut out,
            "restored",
            timer_is_manual(db, "timer-1").await.expect("read again"),
        );

        out
    }

    #[tokio::test]
    async fn dvr_rows_round_trip_on_both_backends() {
        let sqlite = sqlite().await;
        let expected = exercise(&sqlite).await;
        assert!(
            expected.contains(&"manual: true".to_owned()),
            "the manual flag is sticky: {expected:?}"
        );
        assert!(
            expected.contains(&"not-manual: false".to_owned()),
            "{expected:?}"
        );
        assert!(
            expected.contains(&"hidden is an error: true".to_owned()),
            "{expected:?}"
        );
        assert!(
            expected.contains(&"tuner hosts after: true".to_owned()),
            "{expected:?}"
        );

        let Some(test) = PostgresTest::new().await else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
            return;
        };
        let actual = exercise(&test.db).await;
        test.cleanup().await;
        assert_eq!(expected, actual, "the DVR store answers the same on both");
    }
}
