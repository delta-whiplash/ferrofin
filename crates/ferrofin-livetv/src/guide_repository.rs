//! Row reads for the guide's channel projection paths.
//!
//! The SQL boundary keeps raw queries in repository modules; the manager
//! composes these reads with the DTO-service projection in
//! [`crate::manager::FerrofinLiveTvManager`].

use ferrofin_db::Database;
use ferrofin_db::backend::DbDialect;
use ferrofin_db::dialect::{Sql, nocase};
use ferrofin_db::executor::{DbExec, DbRow};
use ferrofin_db::store::guid_to_db;
use ferrofin_db::transfer::Value;
use uuid::Uuid;

use ferrofin_traits::error::{ServiceError, db_err};
use ferrofin_traits::options::InternalItemsQuery;
use ferrofin_traits::persistence::ParentalRestrictions;
use ferrofin_traits::stubs::LiveTvChannelQuery;

use crate::dvr_repository::exec_err;
use crate::projection::{ChannelRow, ChannelUserData, ChannelUserDataRow, ProgramRow};

/// Runs `sql` on `executor`, returning the rows affected.
async fn run(executor: &mut dyn DbExec, sql: &Sql) -> Result<u64, ServiceError> {
    executor.execute(sql).await.map_err(exec_err)
}

/// Runs `sql` on `executor` and reads every row.
async fn read(executor: &mut dyn DbExec, sql: &Sql) -> Result<Vec<DbRow>, ServiceError> {
    executor.fetch_all(sql).await.map_err(exec_err)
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

/// A boolean stored as SQLite's `0`/`1` integer (PostgreSQL's `bigint`).
fn flag(row: &DbRow, name: &str) -> bool {
    row.integer(name).is_some_and(|value| value != 0)
}

/// One [`ChannelRow`] from a channel projection.
fn channel_from_row(row: &DbRow) -> Result<ChannelRow, ServiceError> {
    Ok(ChannelRow {
        id: required_text(row, "Id")?,
        tvg_id: required_text(row, "TvgId")?,
        external_id: row.text("ExternalId").unwrap_or_default().to_owned(),
        name: required_text(row, "Name")?,
        number: optional_text(row, "Number"),
        channel_type: required_text(row, "ChannelType")?,
        date_created: optional_text(row, "DateCreated"),
        image_url: optional_text(row, "ImageUrl"),
    })
}

/// One [`ProgramRow`] from [`PROGRAM_SELECT`]'s projection.
pub(crate) fn program_from_row(row: &DbRow) -> Result<ProgramRow, ServiceError> {
    Ok(ProgramRow {
        id: required_text(row, "Id")?,
        channel_id: required_text(row, "ChannelId")?,
        start_date: required_text(row, "StartDate")?,
        end_date: optional_text(row, "EndDate"),
        title: required_text(row, "Title")?,
        episode_title: optional_text(row, "EpisodeTitle"),
        overview: optional_text(row, "Overview"),
        genres: optional_text(row, "Genres"),
        production_year: optional_i32(row, "ProductionYear"),
        official_rating: optional_text(row, "OfficialRating"),
        is_premiere: flag(row, "IsPremiere"),
        is_repeat: flag(row, "IsRepeat"),
        is_movie: flag(row, "IsMovie"),
        is_series: flag(row, "IsSeries"),
        is_news: flag(row, "IsNews"),
        is_kids: flag(row, "IsKids"),
        is_sports: flag(row, "IsSports"),
        is_live: flag(row, "IsLive"),
        external_id: optional_text(row, "ExternalId"),
        external_series_id: optional_text(row, "ExternalSeriesId"),
        season_number: optional_i32(row, "SeasonNumber"),
        episode_number: optional_i32(row, "EpisodeNumber"),
        date_created: optional_text(row, "DateCreated"),
        show_id: optional_text(row, "ShowId"),
        etag: optional_text(row, "Etag"),
        audio: optional_i32(row, "Audio"),
        is_hd: row.integer("IsHD").map(|value| value != 0),
        original_air_date: optional_text(row, "OriginalAirDate"),
        series_zap2it: optional_text(row, "SeriesZap2It"),
        channel_name: required_text(row, "ChannelName")?,
        channel_number: optional_text(row, "ChannelNumber"),
        channel_media_kind: required_text(row, "ChannelMediaKind")?,
    })
}

/// A user's parental restrictions for a guide read: the item layer's
/// predicate and the query its user's preferences were loaded onto.
pub(crate) type UserRestrictions<'a> =
    Option<&'a (&'a dyn ParentalRestrictions, InternalItemsQuery)>;

/// Pushes the user's maximum rating, blocked unrated kinds and inherited
/// tags, as `TranslateQuery` applies them to the programme or channel items
/// upstream lists: an `EXISTS` over the `BaseItems` row whose id is
/// `id_column`, a trusted column expression (never a value). A guide row whose
/// item is not stored yet is not shown to such a user.
pub(crate) fn push_item_restrictions(
    qb: &mut Sql,
    id_column: &str,
    (filter, user): &(&dyn ParentalRestrictions, InternalItemsQuery),
) {
    qb.push(format!(
        r#"EXISTS (SELECT 1 FROM "BaseItems" bi WHERE bi."Id" = {id_column}"#
    ));
    filter.push_restrictions(qb, user, "bi");
    qb.push(")");
}

/// The columns a guide list read returns, joined to the owning channel for
/// `ChannelName`. Held apart from the filters so the `WHERE`/`ORDER`/`LIMIT`
/// builders can be shared with the total-record count.
pub(crate) const PROGRAM_SELECT: &str = r#"SELECT p."Id",p."ChannelId",p."StartDate",p."EndDate",p."Title",p."EpisodeTitle",
                      p."Overview",p."Genres",p."ProductionYear",p."OfficialRating",p."IsNew",
                      p."IsRepeat",p."IsPremiere",p."IsMovie",p."IsSeries",p."IsNews",p."IsKids",
                      p."IsSports",p."IsLive",p."ExternalId",p."ExternalSeriesId",
                      p."SeasonNumber",p."EpisodeNumber",p."DateCreated",p."ShowId",
                      p."Etag",p."Audio",p."IsHD",p."OriginalAirDate",p."SeriesZap2It",
                      c."Name" AS "ChannelName",c."Number" AS "ChannelNumber",
                      c."ChannelType" AS "ChannelMediaKind"
               FROM "FerrofinLiveTvPrograms" p
               JOIN "FerrofinLiveTvChannels" c ON c."Id" = p."ChannelId""#;
/// The lineup channels the kind filters of `query` keep, in stored
/// (`SortIndex`) order.
///
/// Upstream's `GetInternalChannels` lists the stored channel items, so its
/// kind filters read what the guide refresh stored on them
/// (`save_channel_aggregates`; `TranslateQuery`, v12.4
/// Jellyfin.Server.Implementations/Item/BaseItemRepository.TranslateQuery.cs:206-258,665-677):
/// `IsMovie` and `IsSeries` the item's columns, `IsKids`, `IsNews` and
/// `IsSports` its "Kids", "News" and "Sports" tags: any of the tags asked for,
/// none of those asked against. The "Kids" tag stays once
/// added, so a channel whose kids airing left the guide still matches.
///
/// With `stored_items_only`, a lineup channel is listed only once its item is
/// stored, as upstream lists only the items (a guide refresh writes the lineup
/// before the items). The guide refresh's own mirror reads the whole lineup.
///
/// `restrictions` are the user's parental restrictions, which keep only the
/// channels whose item that user may list.
///
/// # Errors
///
/// Fails when the database read fails.
pub(crate) async fn channel_rows(
    db: &Database,
    query: &LiveTvChannelQuery,
    restrictions: UserRestrictions<'_>,
    stored_items_only: bool,
) -> Result<Vec<ChannelRow>, ServiceError> {
    let mut connection = db.acquire().await.map_err(exec_err)?;
    let sql = channel_rows_query(
        connection.dialect(),
        query,
        restrictions,
        stored_items_only,
        ChannelOrder::Lineup,
    );
    read(&mut connection, &sql)
        .await?
        .iter()
        .map(channel_from_row)
        .collect()
}

/// [`channel_rows`] in the order `GetInternalChannels` asks of the item
/// repository (v12.4 LiveTvManager.cs:113-154): `query`'s keys in its order,
/// led by `(IsFavoriteOrLiked, Descending)` when it sorts favourites first for
/// a user, then `(SortName, Ascending)`, which upstream appends whatever was
/// asked for, as it checks the new query's still empty order. `ApplyOrder`
/// applies them over each channel's stored item
/// ([`crate::manager::push_apply_order`]), the user-data keys over `user`'s
/// rows (the stored user id) (gl-1681).
///
/// # Errors
///
/// Fails when the database read fails.
pub(crate) async fn listed_channel_rows(
    db: &Database,
    query: &LiveTvChannelQuery,
    restrictions: UserRestrictions<'_>,
    stored_items_only: bool,
    user: Option<&str>,
) -> Result<Vec<ChannelRow>, ServiceError> {
    let mut connection = db.acquire().await.map_err(exec_err)?;
    let sql = channel_rows_query(
        connection.dialect(),
        query,
        restrictions,
        stored_items_only,
        ChannelOrder::Listing { user },
    );
    read(&mut connection, &sql)
        .await?
        .iter()
        .map(channel_from_row)
        .collect()
}

/// How [`channel_rows_query`] orders the lineup.
#[derive(Clone, Copy)]
pub(crate) enum ChannelOrder<'a> {
    /// The lineup's stored order, for the guide refresh's own reads.
    Lineup,
    /// [`listed_channel_rows`]' order, over the channel items, with the
    /// user-data keys over `user`'s rows.
    Listing {
        /// The requesting user's stored id.
        user: Option<&'a str>,
    },
}

/// [`channel_rows`]' and [`listed_channel_rows`]' statement, shared with its
/// plan pin.
fn channel_rows_query(
    dialect: DbDialect,
    query: &LiveTvChannelQuery,
    restrictions: UserRestrictions<'_>,
    stored_items_only: bool,
    order: ChannelOrder<'_>,
) -> Sql {
    let mut qb = Sql::new(
        r#"SELECT "FerrofinLiveTvChannels"."Id","FerrofinLiveTvChannels"."TvgId",
                  "FerrofinLiveTvChannels"."ExternalId","FerrofinLiveTvChannels"."Name",
                  "FerrofinLiveTvChannels"."Number","FerrofinLiveTvChannels"."ChannelType",
                  "FerrofinLiveTvChannels"."DateCreated","FerrofinLiveTvChannels"."ImageUrl"
           FROM "FerrofinLiveTvChannels""#,
    );
    // The listing orders on each channel's item. Listing only stored items,
    // the join is that check too, and an inner join keeps the channel table the
    // outer loop. (`CROSS JOIN ... ON` is SQLite's spelling; PostgreSQL
    // rejects `ON` on a cross join.) Without an item store, which only tests
    // run, every item column is NULL and the order is the scan order.
    let listing = matches!(order, ChannelOrder::Listing { .. });
    if listing {
        qb.push(match (stored_items_only, dialect) {
            (true, DbDialect::Postgres) => {
                r#" JOIN "BaseItems" item ON item."Id" = "FerrofinLiveTvChannels"."Id""#
            }
            (true, DbDialect::Sqlite) => {
                r#" CROSS JOIN "BaseItems" item ON item."Id" = "FerrofinLiveTvChannels"."Id""#
            }
            (false, _) => {
                r#" LEFT JOIN "BaseItems" item ON item."Id" = "FerrofinLiveTvChannels"."Id""#
            }
        });
    }
    let mut joiner = " WHERE ";
    // The restrictions' `EXISTS` over the item lists only stored items too.
    if let Some(restrictions) = restrictions {
        qb.push(std::mem::replace(&mut joiner, " AND "));
        push_item_restrictions(&mut qb, r#""FerrofinLiveTvChannels"."Id""#, restrictions);
    } else if stored_items_only && !listing {
        qb.push(std::mem::replace(&mut joiner, " AND "));
        qb.push(
            r#"EXISTS (SELECT 1 FROM "BaseItems" bi WHERE bi."Id" = "FerrofinLiveTvChannels"."Id")"#,
        );
    }
    for (filter, column) in [(query.is_movie, "IsMovie"), (query.is_series, "IsSeries")] {
        if let Some(want) = filter {
            qb.push(std::mem::replace(&mut joiner, " AND "));
            qb.push(format!(
                r#"COALESCE((SELECT bi."{column}" FROM "BaseItems" bi
                     WHERE bi."Id" = "FerrofinLiveTvChannels"."Id"), 0) = "#
            ));
            qb.push("?").bind(Value::Integer(i64::from(want)));
        }
    }
    // Upstream gathers the kinds asked for as one tag list and the kinds asked
    // against as one excluded list: a channel matches when it carries any of
    // the first and none of the second.
    let kinds = [
        (query.is_kids, "Kids"),
        (query.is_news, "News"),
        (query.is_sports, "Sports"),
    ];
    for want in [true, false] {
        let tags: Vec<String> = kinds
            .iter()
            .filter(|(filter, _)| *filter == Some(want))
            .map(|(_, tag)| ferrofin_util::string_extensions::get_clean_value(tag))
            .collect();
        if tags.is_empty() {
            continue;
        }
        qb.push(std::mem::replace(&mut joiner, " AND "));
        if !want {
            qb.push("NOT ");
        }
        qb.push(
            r#"EXISTS (SELECT 1 FROM "ItemValuesMap" m
               JOIN "ItemValues" v ON v."ItemValueId" = m."ItemValueId"
               WHERE m."ItemId" = "FerrofinLiveTvChannels"."Id" AND v."Type" = "#,
        )
        .push("?")
        .bind(Value::Integer(i64::from(i32::from(
            ferrofin_db::enums::ItemValueType::Tags,
        ))))
        .push(r#" AND v."CleanValue" IN ("#);
        for (index, tag) in tags.into_iter().enumerate() {
            if index > 0 {
                qb.push(", ");
            }
            qb.push("?").bind(Value::Text(tag));
        }
        qb.push("))");
    }
    match order {
        ChannelOrder::Lineup => {
            qb.push(
                r#" ORDER BY "FerrofinLiveTvChannels"."SortIndex", "FerrofinLiveTvChannels"."Name""#,
            );
        }
        ChannelOrder::Listing { user } => {
            use ferrofin_model::dto::SortOrder;
            use ferrofin_model::live_tv::ItemSortBy;

            let direction = query.sort_order.unwrap_or(SortOrder::Ascending);
            let mut keys: Vec<(ItemSortBy, SortOrder)> =
                query.sort_by.iter().map(|by| (*by, direction)).collect();
            // With no user upstream reads the missing user's id and fails;
            // here favourite sorting then sorts nothing.
            if query.enable_favorite_sorting && user.is_some() {
                keys.insert(0, (ItemSortBy::IsFavoriteOrLiked, SortOrder::Descending));
            }
            keys.push((ItemSortBy::SortName, SortOrder::Ascending));
            crate::manager::push_apply_order(&mut qb, dialect, &keys, user, r#"item."StartDate""#);
        }
    }
    qb
}

/// One channel by id, or `None` when unknown.
///
/// # Errors
///
/// Fails when the database read fails.
pub async fn channel_row(db: &Database, id: Uuid) -> Result<Option<ChannelRow>, ServiceError> {
    let mut connection = db.acquire().await.map_err(exec_err)?;
    let mut sql = Sql::new(
        r#"SELECT "Id","TvgId","ExternalId","Name","Number","ChannelType","DateCreated"
           FROM "FerrofinLiveTvChannels" WHERE "Id" = ?1"#,
    );
    sql.bind(Value::Text(guid_to_db(id)));
    read(&mut connection, &sql)
        .await?
        .first()
        .map(channel_from_row)
        .transpose()
}

/// The channels among `ids`, keyed by their `Uuid`.
///
/// One query for a whole page: `AddChannelInfo` runs over every DTO the
/// projection produced, and a per-DTO lookup would be an N+1 on the channel
/// list. Ids that are not channels are simply absent from the map, which is
/// how a mixed page (an ordinary `/Items` response) costs one query and
/// changes nothing.
///
/// # Errors
///
/// Fails when the database read fails.
pub async fn channel_rows_by_ids(
    db: &Database,
    ids: &[Uuid],
) -> Result<std::collections::HashMap<Uuid, ChannelRow>, ServiceError> {
    let mut out = std::collections::HashMap::new();
    // One bind per id, so the page has to be chunked: a recursive `/Items` page
    // can name thousands of items and a channel only has to be one of them for
    // this lookup to run.
    for chunk in ferrofin_db::padded_in_chunks(ids) {
        let mut sql = Sql::new(
            r#"SELECT "Id","TvgId","ExternalId","Name","Number","ChannelType","DateCreated"
           FROM "FerrofinLiveTvChannels" WHERE "Id" IN ("#,
        );
        for (index, id) in chunk.into_iter().enumerate() {
            if index > 0 {
                sql.push(", ");
            }
            sql.push("?");
            sql.bind(Value::Text(guid_to_db(*id)));
        }
        sql.push(")");
        let mut connection = db.acquire().await.map_err(exec_err)?;
        for row in read(&mut connection, &sql).await? {
            let channel = channel_from_row(&row)?;
            if let Ok(id) = Uuid::parse_str(&channel.id) {
                out.insert(id, channel);
            }
        }
    }
    Ok(out)
}

/// One channel's stored guide programmes, channel-joined.
///
/// The guide mirror's unit of work. Whatever `insert_programs` left in
/// `FerrofinLiveTvPrograms` after the whole refresh is upstream's
/// `newProgramIdList` across every service, and upstream stores it one channel
/// at a time: `RefreshChannelsInternal` reads each channel's existing
/// programmes (`ChannelIds = [currentChannel.Id]`, v12.4
/// src/Jellyfin.LiveTv/Guide/GuideManager.cs:250-255) and creates or updates
/// them before it moves on. Reading the table one channel at a time keeps the
/// mirror's memory to one channel's airings rather than the whole guide's. The
/// `("ChannelId", "StartDate")` index serves it.
///
/// # Errors
///
/// Fails when the database read fails.
pub async fn channel_program_rows(
    db: &Database,
    channel_id: &str,
) -> Result<Vec<ProgramRow>, ServiceError> {
    let mut connection = db.acquire().await.map_err(exec_err)?;
    let rows = read(&mut connection, &channel_program_rows_query(channel_id)).await?;
    rows.iter().map(program_from_row).collect()
}

/// [`channel_program_rows`]'s statement, shared with its plan pin.
fn channel_program_rows_query(channel_id: &str) -> Sql {
    let mut sql = Sql::new(PROGRAM_SELECT);
    sql.push(r#" WHERE p."ChannelId" = ?1"#);
    sql.bind(Value::Text(channel_id.to_owned()));
    sql
}

/// The guide programmes among `ids`, keyed by their `Uuid`.
///
/// One query for a whole page, for the same reason [`channel_rows_by_ids`] is:
/// the `DtoService` seam runs over every DTO on an `/Items` page and a per-DTO
/// lookup would be an N+1. Ids that are not programmes are simply absent from
/// the map, which is how a mixed page costs one query and changes nothing.
///
/// # Errors
///
/// Fails when the database read fails.
pub async fn program_rows_by_ids(
    db: &Database,
    ids: &[Uuid],
) -> Result<std::collections::HashMap<Uuid, ProgramRow>, ServiceError> {
    let mut out = std::collections::HashMap::new();
    for chunk in ferrofin_db::padded_in_chunks(ids) {
        let mut sql = Sql::new(PROGRAM_SELECT);
        sql.push(r#" WHERE p."Id" IN ("#);
        for (index, id) in chunk.into_iter().enumerate() {
            if index > 0 {
                sql.push(", ");
            }
            sql.push("?");
            sql.bind(Value::Text(guid_to_db(*id)));
        }
        sql.push(")");
        let mut connection = db.acquire().await.map_err(exec_err)?;
        for row in read(&mut connection, &sql).await? {
            let program = program_from_row(&row)?;
            if let Ok(id) = Uuid::parse_str(&program.id) {
                out.insert(id, program);
            }
        }
    }
    Ok(out)
}

/// The user's channel user-data rows, keyed by the stored channel id. Backs
/// the favourite and like filters, which upstream pushes into the item
/// repository's SQL.
///
/// # Errors
///
/// Fails when the database read fails.
pub async fn channel_user_data(
    db: &Database,
    user_id: Uuid,
) -> Result<ChannelUserData, ServiceError> {
    let mut connection = db.acquire().await.map_err(exec_err)?;
    let mut sql = Sql::new(
        r#"SELECT ud."ItemId", ud."IsFavorite", ud."Rating"
           FROM "UserData" ud
           JOIN "FerrofinLiveTvChannels" c ON c."Id" = ud."ItemId"
           WHERE ud."UserId" = ?1 AND ud."CustomDataKey" = lower(ud."ItemId")"#,
    );
    sql.bind(Value::Text(guid_to_db(user_id)));
    Ok(read(&mut connection, &sql)
        .await?
        .into_iter()
        .filter_map(|row| {
            Some((
                row.text("ItemId")?.to_owned(),
                ChannelUserDataRow {
                    is_favorite: flag(&row, "IsFavorite"),
                    rating: match row.get("Rating") {
                        Some(Value::Real(rating)) => Some(*rating),
                        Some(Value::Integer(rating)) => i32::try_from(*rating).ok().map(f64::from),
                        _ => None,
                    },
                },
            ))
        })
        .collect())
}

/// One channel of a tuner host's stored lineup, as the guide-binding path
/// needs it.
///
/// The stored [`id`](Self::id) is Ferrofin's internal channel key;
/// [`external_id`](Self::external_id) is the `ChannelInfo.Id` the owning
/// [`TunerHost`](crate::tuner_host::TunerHost) minted — `m3u_{md5}{md5}` for a
/// playlist, `hdhr_{GuideNumber}` for an HDHomeRun. It is READ, never
/// re-derived here: re-deriving it in the M3U shape would mislabel every
/// HDHomeRun channel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TunerLineupRow {
    /// The stored channel id (Ferrofin's internal key).
    pub id: String,
    /// The playlist's `tvg-id` — `ChannelInfo.TunerChannelId`.
    pub tvg_id: String,
    /// The display name.
    pub name: String,
    /// The channel number, or empty when the playlist carried none.
    pub number: String,
    /// The tuner host's `ChannelInfo.Id` for this channel.
    pub external_id: String,
}

/// The user's channel user-data rows keyed by the stored channel id, in the
/// shape `LiveTvManager.GetRecommendationScore` reads:
/// `(Likes, IsFavorite, PlayCount)`.
///
/// Kept apart from [`channel_user_data`] because the recommendation score wants
/// `Likes`/`PlayCount` and the filters want `Rating`; one query returning both
/// shapes would make every favourite-filtered guide read pay for columns it
/// throws away.
///
/// # Errors
///
/// Fails when the database read fails.
pub async fn channel_recommendation_data(
    db: &Database,
    user_id: Uuid,
) -> Result<std::collections::HashMap<String, (Option<bool>, bool, i32)>, ServiceError> {
    let mut connection = db.acquire().await.map_err(exec_err)?;
    let mut sql = Sql::new(
        r#"SELECT ud."ItemId", ud."Likes", ud."IsFavorite", ud."PlayCount"
           FROM "UserData" ud
           JOIN "FerrofinLiveTvChannels" c ON c."Id" = ud."ItemId"
           WHERE ud."UserId" = ?1 AND ud."CustomDataKey" = lower(ud."ItemId")"#,
    );
    sql.bind(Value::Text(guid_to_db(user_id)));
    Ok(read(&mut connection, &sql)
        .await?
        .into_iter()
        .filter_map(|row| {
            Some((
                row.text("ItemId")?.to_owned(),
                (
                    row.integer("Likes").map(|likes| likes != 0),
                    flag(&row, "IsFavorite"),
                    i32::try_from(row.integer("PlayCount").unwrap_or_default()).unwrap_or(i32::MAX),
                ),
            ))
        })
        .collect())
}

/// One tuner host's stored lineup, in playlist order.
///
/// Backs the guide refresh's channel binding, which reads it right after the
/// refresh stored the lineup it fetched. The channel-mapping dialog reads each
/// tuner live instead, as upstream's `GetChannelsForListingsProvider` does.
///
/// # Errors
///
/// Fails when the database read fails.
pub async fn tuner_lineup(
    db: &Database,
    tuner_host_id: &str,
) -> Result<Vec<TunerLineupRow>, ServiceError> {
    let mut connection = db.acquire().await.map_err(exec_err)?;
    let dialect = connection.dialect();
    let mut sql = Sql::new(format!(
        r#"SELECT "Id","TvgId","Name","Number","ExternalId" FROM "FerrofinLiveTvChannels"
           WHERE {} = {} ORDER BY "SortIndex", "Name""#,
        nocase(r#""TunerHostId""#, dialect),
        nocase("?1", dialect),
    ));
    sql.bind(Value::Text(tuner_host_id.to_owned()));
    read(&mut connection, &sql)
        .await?
        .iter()
        .map(|r| {
            Ok(TunerLineupRow {
                id: required_text(r, "Id")?,
                tvg_id: required_text(r, "TvgId")?,
                name: required_text(r, "Name")?,
                number: optional_text(r, "Number").unwrap_or_default(),
                external_id: required_text(r, "ExternalId")?,
            })
        })
        .collect()
}

/// Every channel id currently cached.
///
/// Backs the `CleanDatabase(newChannelIdList, [LiveTvChannel], …)` half of the
/// guide refresh, and the programme mirror's walk over the lineup, one channel
/// at a time.
///
/// # Errors
///
/// Fails when the database read fails.
pub async fn all_channel_ids(db: &Database) -> Result<Vec<String>, ServiceError> {
    let mut connection = db.acquire().await.map_err(exec_err)?;
    Ok(read(
        &mut connection,
        &Sql::new(r#"SELECT "Id" FROM "FerrofinLiveTvChannels""#),
    )
    .await?
    .iter()
    .filter_map(|row| row.text("Id").map(str::to_owned))
    .collect())
}

/// Deletes the channels whose ids are listed (their airings go with them,
/// through the programme table's foreign key).
///
/// # Errors
///
/// Fails when the database write fails.
pub async fn delete_channels(db: &Database, ids: &[String]) -> Result<(), ServiceError> {
    delete_by_id(db, "FerrofinLiveTvChannels", ids).await
}

/// Every programme id currently cached.
///
/// Backs the port of `GuideManager.CleanDatabase`, which lists every stored
/// `LiveTvProgram` and deletes the ones the refresh pass did not re-emit.
///
/// # Errors
///
/// Fails when the database read fails.
pub async fn all_program_ids(db: &Database) -> Result<Vec<String>, ServiceError> {
    let mut connection = db.acquire().await.map_err(exec_err)?;
    Ok(read(
        &mut connection,
        &Sql::new(r#"SELECT "Id" FROM "FerrofinLiveTvPrograms""#),
    )
    .await?
    .iter()
    .filter_map(|row| row.text("Id").map(str::to_owned))
    .collect())
}

/// Deletes the programmes whose ids are listed.
///
/// The second half of the [`all_program_ids`] pair: `CleanDatabase` deletes the
/// stale rows one item at a time upstream; here they go in
/// [`ferrofin_db::BATCH_BIND_CHUNK`]-sized chunks.
///
/// # Errors
///
/// Fails when the database write fails.
pub async fn delete_programs(db: &Database, ids: &[String]) -> Result<(), ServiceError> {
    delete_by_id(db, "FerrofinLiveTvPrograms", ids).await
}

/// The items among `ids` that have a tag in `ItemValues`, which the blocked
/// and allowed tag rules read: the guide refresh asks it of its programmes and
/// of its channels. An item stored before the guide indexed its tags has none,
/// so the refresh writes them once.
///
/// # Errors
///
/// Fails when the database read fails.
pub(crate) async fn programs_with_tag_values(
    db: &Database,
    ids: &[Uuid],
) -> Result<std::collections::HashSet<Uuid>, ServiceError> {
    let mut out = std::collections::HashSet::new();
    for chunk in ferrofin_db::padded_in_chunks(ids) {
        let mut sql = Sql::new(
            r#"SELECT DISTINCT m."ItemId" FROM "ItemValuesMap" m
               JOIN "ItemValues" v ON v."ItemValueId" = m."ItemValueId"
               WHERE v."Type" = ? AND m."ItemId" IN ("#,
        );
        sql.bind(Value::Integer(i64::from(i32::from(
            ferrofin_db::enums::ItemValueType::Tags,
        ))));
        for (index, id) in chunk.into_iter().enumerate() {
            if index > 0 {
                sql.push(", ");
            }
            sql.push("?");
            sql.bind(Value::Text(guid_to_db(*id)));
        }
        sql.push(")");
        let mut connection = db.acquire().await.map_err(exec_err)?;
        for row in read(&mut connection, &sql).await? {
            if let Some(id) = row.text("ItemId").and_then(|id| Uuid::parse_str(id).ok()) {
                out.insert(id);
            }
        }
    }
    Ok(out)
}

/// The ids of the airings stored on one channel, read on `conn`: inside a
/// guide write's transaction, which removes those it did not re-emit.
///
/// # Errors
///
/// Fails when the database read fails.
pub(crate) async fn channel_program_ids(
    conn: &mut dyn DbExec,
    channel_id: &str,
) -> Result<Vec<String>, ServiceError> {
    let mut sql = Sql::new(r#"SELECT "Id" FROM "FerrofinLiveTvPrograms" WHERE "ChannelId" = ?1"#);
    sql.bind(Value::Text(channel_id.to_owned()));
    Ok(read(conn, &sql)
        .await?
        .iter()
        .filter_map(|row| row.text("Id").map(str::to_owned))
        .collect())
}

/// [`delete_programs`] on `conn`: inside a guide write's transaction.
///
/// # Errors
///
/// Fails when the database write fails.
pub(crate) async fn delete_programs_in(
    conn: &mut dyn DbExec,
    ids: &[String],
) -> Result<(), ServiceError> {
    for chunk in ids.chunks(ferrofin_db::BATCH_BIND_CHUNK) {
        run(
            conn,
            &delete_by_id_statement("FerrofinLiveTvPrograms", chunk),
        )
        .await?;
    }
    Ok(())
}

/// Deletes rows of `table` by id, in [`ferrofin_db::BATCH_BIND_CHUNK`]-sized chunks.
///
/// `table` is one of two crate-private literals, never caller input.
async fn delete_by_id(
    db: &Database,
    table: &'static str,
    ids: &[String],
) -> Result<(), ServiceError> {
    let mut connection = db.acquire_writer().await.map_err(exec_err)?;
    for chunk in ids.chunks(ferrofin_db::BATCH_BIND_CHUNK) {
        run(&mut connection, &delete_by_id_statement(table, chunk)).await?;
    }
    Ok(())
}

/// The statement deleting the rows of `table` whose ids are `ids`.
fn delete_by_id_statement(table: &'static str, ids: &[String]) -> Sql {
    let mut sql = Sql::new(format!(r#"DELETE FROM "{table}" WHERE "Id" IN ("#));
    for (index, id) in ids.iter().enumerate() {
        if index > 0 {
            sql.push(", ");
        }
        sql.push("?");
        sql.bind(Value::Text(id.clone()));
    }
    sql.push(")");
    sql
}

/// The tuner-host configuration table.
pub const TUNER_HOSTS_TABLE: &str = "FerrofinLiveTvTunerHosts";
/// The listings-provider configuration table.
pub const LISTING_PROVIDERS_TABLE: &str = "FerrofinLiveTvListingProviders";

/// The stored spelling of a configuration row's id, when one matches `wanted`
/// case-insensitively.
///
/// Backs the `Array.FindIndex(..., OrdinalIgnoreCase)` half of
/// `TunerHostManager.SaveTunerHost` / `ListingsManager.SaveListingProvider`: a
/// client id that names no existing row is discarded and a fresh one minted,
/// and a matched row is renamed to the posted spelling as it is replaced
/// ([`store_tuner_host`], [`store_listing_provider`]).
///
/// # Errors
///
/// Fails when the database read fails.
pub async fn existing_config_id(
    db: &Database,
    table: &'static str,
    wanted: &str,
) -> Result<Option<String>, ServiceError> {
    // `table` is one of the two crate constants above, never caller input.
    let mut connection = db.acquire().await.map_err(exec_err)?;
    let dialect = connection.dialect();
    let mut sql = Sql::new(format!(
        r#"SELECT "Id" FROM "{table}" WHERE {} = {}"#,
        nocase(r#""Id""#, dialect),
        nocase("?1", dialect),
    ));
    sql.bind(Value::Text(wanted.to_owned()));
    Ok(read(&mut connection, &sql)
        .await?
        .first()
        .and_then(|row| row.text("Id").map(str::to_owned)))
}

/// Stores a listings provider's row (`Type`, `Path` and the JSON `Data`),
/// first renaming the stored row to `id` when `renamed_from` is the same id
/// spelled differently.
///
/// The configuration half of `ListingsManager.SaveListingProvider`, whose
/// `config.ListingProviders[index] = info` keeps the posted spelling of a
/// matched id. One transaction, so a failed write leaves the old row as it was.
///
/// # Errors
///
/// Fails when the database write fails.
pub async fn store_listing_provider(
    db: &Database,
    renamed_from: Option<&str>,
    id: &str,
    provider_type: &str,
    path: &str,
    data: &str,
) -> Result<(), ServiceError> {
    let mut tx = db.begin_write().await.map_err(exec_err)?;
    if let Some(stored) = renamed_from.filter(|stored| *stored != id) {
        let mut sql =
            Sql::new(r#"UPDATE "FerrofinLiveTvListingProviders" SET "Id" = ?1 WHERE "Id" = ?2"#);
        sql.bind(Value::Text(id.to_owned()))
            .bind(Value::Text(stored.to_owned()));
        run(&mut tx, &sql).await?;
    }
    let mut sql = Sql::new(
        r#"INSERT INTO "FerrofinLiveTvListingProviders" ("Id","Type","Path","Data") VALUES (?1,?2,?3,?4)
           ON CONFLICT("Id") DO UPDATE SET "Type"=excluded."Type","Path"=excluded."Path","Data"=excluded."Data""#,
    );
    sql.bind(Value::Text(id.to_owned()))
        .bind(Value::Text(provider_type.to_owned()))
        .bind(Value::Text(path.to_owned()))
        .bind(Value::Text(data.to_owned()));
    run(&mut tx, &sql).await?;
    tx.commit().await.map_err(exec_err)
}

/// Stores a tuner host's row (`Url`, `Type` and the JSON `Data`), first
/// renaming the stored row, and every channel row that names it, to `id` when
/// `renamed_from` is the same id spelled differently.
///
/// The configuration half of `TunerHostManager.SaveTunerHost`, whose
/// `config.TunerHosts[index] = info` keeps the posted spelling of a matched id.
/// Channel ids do not derive from the tuner id, so a rename moves no channel or
/// its user data. One transaction, so a failed write leaves the old rows as
/// they were. Once committed, the cached answer of whether a tuner exists is
/// dropped ([`Database::invalidate_live_tv_tuner_hosts`]).
///
/// # Errors
///
/// Fails when the database write fails.
pub async fn store_tuner_host(
    db: &Database,
    renamed_from: Option<&str>,
    id: &str,
    url: &str,
    tuner_type: &str,
    data: &str,
) -> Result<(), ServiceError> {
    let mut tx = db.begin_write().await.map_err(exec_err)?;
    if let Some(stored) = renamed_from.filter(|stored| *stored != id) {
        let mut sql =
            Sql::new(r#"UPDATE "FerrofinLiveTvTunerHosts" SET "Id" = ?1 WHERE "Id" = ?2"#);
        sql.bind(Value::Text(id.to_owned()))
            .bind(Value::Text(stored.to_owned()));
        run(&mut tx, &sql).await?;
        let mut sql = Sql::new(
            r#"UPDATE "FerrofinLiveTvChannels" SET "TunerHostId" = ?1 WHERE "TunerHostId" = ?2"#,
        );
        sql.bind(Value::Text(id.to_owned()))
            .bind(Value::Text(stored.to_owned()));
        run(&mut tx, &sql).await?;
    }
    let mut sql = Sql::new(
        r#"INSERT INTO "FerrofinLiveTvTunerHosts" ("Id","Url","Type","Data") VALUES (?1,?2,?3,?4)
           ON CONFLICT("Id") DO UPDATE SET "Url"=excluded."Url","Type"=excluded."Type","Data"=excluded."Data""#,
    );
    sql.bind(Value::Text(id.to_owned()))
        .bind(Value::Text(url.to_owned()))
        .bind(Value::Text(tuner_type.to_owned()))
        .bind(Value::Text(data.to_owned()));
    run(&mut tx, &sql).await?;
    tx.commit().await.map_err(exec_err)?;
    db.invalidate_live_tv_tuner_hosts();
    Ok(())
}

/// The tuner-facing external id of one channel, or `None` when the lineup does
/// not hold it (or holds it empty, as a row written before migration 0023).
///
/// This is `SeriesTimerInfo.ChannelId`/`TimerInfo.ChannelId` upstream — the id
/// the internal channel GUID was derived from, published on every timer DTO as
/// `ExternalChannelId` (`LiveTvDtoService.cs:69`, `:137`).
///
/// # Errors
///
/// Fails when the read fails.
pub async fn channel_external_id(
    db: &Database,
    channel_id: Uuid,
) -> Result<Option<String>, ServiceError> {
    let mut connection = db.acquire().await.map_err(exec_err)?;
    let mut sql = Sql::new(r#"SELECT "ExternalId" FROM "FerrofinLiveTvChannels" WHERE "Id" = ?1"#);
    sql.bind(Value::Text(guid_to_db(channel_id)));
    Ok(read(&mut connection, &sql)
        .await?
        .first()
        .and_then(|row| row.text("ExternalId").map(str::to_owned))
        .filter(|e| !e.is_empty()))
}

/// Whether any tuner host row exists.
///
/// Backs the synchronous `has_tuner_hosts` flag the "Refresh Guide" task's
/// hidden rule polls: a row count rather than a DTO read, so a single
/// undeserializable `Data` blob cannot make a configured tuner vanish.
///
/// # Errors
///
/// Fails when the database read fails.
pub async fn tuner_hosts_exist(db: &Database) -> Result<bool, ServiceError> {
    let mut connection = db.acquire().await.map_err(|error| db_err(error.into()))?;
    let rows = connection
        .fetch_all(&Sql::new(
            r#"SELECT EXISTS(SELECT 1 FROM "FerrofinLiveTvTunerHosts")"#,
        ))
        .await
        .map_err(|error| db_err(error.into()))?;
    // The expression has no name to rely on across backends (`EXISTS(...)` on
    // SQLite, `exists` on PostgreSQL), so the only column is read by position.
    let exists = rows
        .first()
        .and_then(|row| row.at(0))
        .and_then(|value| match value {
            ferrofin_db::transfer::Value::Integer(integer) => Some(*integer),
            _ => None,
        })
        .unwrap_or_default();
    Ok(exists != 0)
}

/// The tuner stream URL and owning tuner-host id of one channel, or `None`
/// when the id is not a known channel — what opening a live stream starts from.
///
/// # Errors
///
/// Fails when the database read fails.
pub async fn channel_stream_source(
    db: &Database,
    id: Uuid,
) -> Result<Option<(crate::tuner_host::StoredChannel, String)>, ServiceError> {
    let mut connection = db.acquire().await.map_err(exec_err)?;
    let mut sql = Sql::new(
        r#"SELECT "StreamUrl","TunerHostId","ExternalId","IsHd","VideoCodec","AudioCodec"
           FROM "FerrofinLiveTvChannels" WHERE "Id" = ?1"#,
    );
    sql.bind(Value::Text(guid_to_db(id)));
    let rows = read(&mut connection, &sql).await?;
    let Some(r) = rows.first() else {
        return Ok(None);
    };
    Ok(Some((
        crate::tuner_host::StoredChannel {
            external_id: required_text(r, "ExternalId")?,
            path: required_text(r, "StreamUrl")?,
            // `ChannelInfo.IsHD` is `bool?`: NULL is "the tuner did not
            // say", which `HdHomerunHost.GetMediaSource` reads as `?? true`.
            is_hd: r.integer("IsHd").map(|v| v != 0),
            video_codec: optional_text(r, "VideoCodec"),
            audio_codec: optional_text(r, "AudioCodec"),
        },
        required_text(r, "TunerHostId")?,
    )))
}

/// Seeding helpers for the manager's channel tests (they live here so the raw
/// SQL stays inside the repository boundary).
#[cfg(test)]
#[allow(clippy::missing_errors_doc)] // test seeding helpers; every error is "the write failed"
pub mod test_support {
    use super::{ChannelUserDataRow, Database, PROGRAM_SELECT, ProgramRow, Sql, Value, db_err};
    use ferrofin_db::backend::DbDialect;
    use ferrofin_traits::error::ServiceError;

    /// From now on, counts each programme row written to `BaseItems` (an
    /// insert, or an upsert that updates the stored row) and each
    /// `ItemValuesMap` link written or removed. Call it once per database.
    pub async fn count_program_writes(db: &Database) -> Result<(), ServiceError> {
        for statement in [
            r#"CREATE TABLE "TestProgramWrites" ("Kind" TEXT, "Id" TEXT)"#,
            r#"CREATE TRIGGER "TestProgramInserted" AFTER INSERT ON "BaseItems"
               WHEN NEW."Type" = 'MediaBrowser.Controller.LiveTv.LiveTvProgram'
               BEGIN INSERT INTO "TestProgramWrites" VALUES ('item', NEW."Id"); END"#,
            r#"CREATE TRIGGER "TestProgramUpdated" AFTER UPDATE ON "BaseItems"
               WHEN NEW."Type" = 'MediaBrowser.Controller.LiveTv.LiveTvProgram'
               BEGIN INSERT INTO "TestProgramWrites" VALUES ('item', NEW."Id"); END"#,
            r#"CREATE TRIGGER "TestValueLinked" AFTER INSERT ON "ItemValuesMap"
               BEGIN INSERT INTO "TestProgramWrites" VALUES ('value', NEW."ItemId"); END"#,
            r#"CREATE TRIGGER "TestValueUnlinked" AFTER DELETE ON "ItemValuesMap"
               BEGIN INSERT INTO "TestProgramWrites" VALUES ('value', OLD."ItemId"); END"#,
        ] {
            sqlx::query(statement)
                .execute(db.writer())
                .await
                .map_err(db_err)?;
        }
        Ok(())
    }

    /// The writes [`count_program_writes`] has counted since it started, or
    /// since the last call: `(programme rows, value links)`.
    pub async fn take_program_writes(db: &Database) -> Result<(i64, i64), ServiceError> {
        let counts = sqlx::query_as(
            r#"SELECT COALESCE(SUM("Kind" = 'item'), 0), COALESCE(SUM("Kind" = 'value'), 0)
               FROM "TestProgramWrites""#,
        )
        .fetch_one(db.pool())
        .await
        .map_err(db_err)?;
        sqlx::query(r#"DELETE FROM "TestProgramWrites""#)
            .execute(db.writer())
            .await
            .map_err(db_err)?;
        Ok(counts)
    }

    /// Every stored guide programme, channel-joined, in one read.
    pub async fn program_rows(db: &Database) -> Result<Vec<ProgramRow>, ServiceError> {
        sqlx::query_as(PROGRAM_SELECT)
            .fetch_all(db.pool())
            .await
            .map_err(db_err)
    }

    /// The `EXPLAIN QUERY PLAN` details of [`super::channel_program_rows`]'s
    /// statement, in plan order.
    pub async fn channel_program_rows_plan(
        db: &Database,
        channel_id: &str,
    ) -> Result<Vec<String>, ServiceError> {
        plan_sql(db, super::channel_program_rows_query(channel_id)).await
    }

    /// The `EXPLAIN QUERY PLAN` details of [`super::listed_channel_rows`]'
    /// statement for `query`, `restrictions`, `stored_items_only` and `user`,
    /// in plan order.
    pub(crate) async fn channel_rows_plan(
        db: &Database,
        query: &super::LiveTvChannelQuery,
        restrictions: super::UserRestrictions<'_>,
        stored_items_only: bool,
        user: Option<&str>,
    ) -> Result<Vec<String>, ServiceError> {
        plan_sql(
            db,
            super::channel_rows_query(
                DbDialect::Sqlite,
                query,
                restrictions,
                stored_items_only,
                super::ChannelOrder::Listing { user },
            ),
        )
        .await
    }

    /// The `EXPLAIN QUERY PLAN` details of `sql`'s statement, in plan order.
    pub async fn plan_sql(db: &Database, sql: Sql) -> Result<Vec<String>, ServiceError> {
        use sqlx::Arguments as _;
        let mut arguments = sqlx::sqlite::SqliteArguments::default();
        for bind in sql.binds() {
            match &bind.value {
                Value::Null => arguments.add(None::<i64>),
                Value::Integer(integer) => arguments.add(*integer),
                Value::Real(real) => arguments.add(*real),
                Value::Text(text) => arguments.add(text.as_str()),
                Value::Blob(blob) => arguments.add(blob.as_slice()),
            }
            .map_err(|error| ServiceError::Backend(error.to_string()))?;
        }
        let text = format!("EXPLAIN QUERY PLAN {}", sql.render(DbDialect::Sqlite));
        let rows = sqlx::query_with(sqlx::AssertSqlSafe(text), arguments)
            .fetch_all(db.pool())
            .await
            .map_err(db_err)?;
        Ok(rows
            .iter()
            .map(|row| sqlx::Row::get::<String, _>(row, "detail"))
            .collect())
    }

    /// Overwrites a configuration row's `Data` with JSON that no longer parses;
    /// `table` is [`super::TUNER_HOSTS_TABLE`] or
    /// [`super::LISTING_PROVIDERS_TABLE`].
    pub async fn corrupt_config_data(
        db: &Database,
        table: &'static str,
        id: &str,
    ) -> Result<(), ServiceError> {
        let sql = format!(r#"UPDATE "{table}" SET "Data" = '{{' WHERE "Id" = ?1"#);
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(id)
            .execute(db.writer())
            .await
            .map_err(db_err)?;
        Ok(())
    }

    /// Inserts the minimal `BaseItems` row `UserData`'s FK needs for an item id.
    pub async fn seed_base_item_stub(db: &Database, id_db: &str) -> Result<(), ServiceError> {
        sqlx::query(
            r#"INSERT INTO "BaseItems"
               ("Id","Type","IsFolder","IsInMixedFolder","IsLocked","IsMovie",
                "IsRepeat","IsSeries","IsVirtualItem")
               VALUES (?1, 'MediaBrowser.Controller.LiveTv.LiveTvChannel', 0,0,0,0,0,0,0)"#,
        )
        .bind(id_db)
        .execute(db.writer())
        .await
        .map_err(db_err)?;
        Ok(())
    }

    /// The stored `BaseItems` channel-item rows as
    /// `(Id, ParentId, TopParentId)`, id-ordered — what the guide refresh's
    /// `BaseItems` mirror wrote.
    pub async fn stored_channel_items(
        db: &Database,
    ) -> Result<Vec<(String, Option<String>, Option<String>)>, ServiceError> {
        sqlx::query_as(
            r#"SELECT "Id","ParentId","TopParentId" FROM "BaseItems"
               WHERE "Type" = ?1 ORDER BY "Id""#,
        )
        .bind(crate::projection::CHANNEL_TYPE_NAME)
        .fetch_all(db.pool())
        .await
        .map_err(db_err)
    }

    /// Every channel item's `AncestorIds` rows as `(ItemId, ParentItemId)`,
    /// ordered.
    pub async fn channel_ancestors(db: &Database) -> Result<Vec<(String, String)>, ServiceError> {
        sqlx::query_as(
            r#"SELECT a."ItemId", a."ParentItemId" FROM "AncestorIds" a
               JOIN "BaseItems" bi ON bi."Id" = a."ItemId"
               WHERE bi."Type" = ?1 ORDER BY 1, 2"#,
        )
        .bind(crate::projection::CHANNEL_TYPE_NAME)
        .fetch_all(db.pool())
        .await
        .map_err(db_err)
    }

    /// The stored `BaseItems` programme-item rows as
    /// `(Id, ParentId, TopParentId, PresentationUniqueKey)`, id-ordered — what
    /// the guide refresh's `BaseItems` mirror wrote.
    ///
    /// # Errors
    ///
    /// Fails when the database read fails.
    pub async fn stored_program_items(
        db: &Database,
    ) -> Result<Vec<(String, Option<String>, Option<String>, Option<String>)>, ServiceError> {
        sqlx::query_as(
            r#"SELECT "Id","ParentId","TopParentId","PresentationUniqueKey" FROM "BaseItems"
               WHERE "Type" = ?1 ORDER BY "Id""#,
        )
        .bind(crate::projection::PROGRAM_TYPE_NAME)
        .fetch_all(db.pool())
        .await
        .map_err(db_err)
    }

    /// Every channel's `(Name, ImageUrl)`, name-ordered.
    pub async fn channel_logos(
        db: &Database,
    ) -> Result<Vec<(String, Option<String>)>, ServiceError> {
        sqlx::query_as(r#"SELECT "Name", "ImageUrl" FROM "FerrofinLiveTvChannels" ORDER BY "Name""#)
            .fetch_all(db.pool())
            .await
            .map_err(db_err)
    }

    /// Every stored image row as `(Path, DateModified)`, the date as its stored
    /// text, path-ordered.
    pub async fn image_rows(db: &Database) -> Result<Vec<(String, Option<String>)>, ServiceError> {
        sqlx::query_as(r#"SELECT "Path", "DateModified" FROM "BaseItemImageInfos" ORDER BY "Path""#)
            .fetch_all(db.pool())
            .await
            .map_err(db_err)
    }

    /// Every programme item's genre links as `(Id, genre)`, ordered — the
    /// `ItemValues` the guide refresh's mirror wrote for its airings.
    pub async fn program_genre_links(db: &Database) -> Result<Vec<(String, String)>, ServiceError> {
        sqlx::query_as(
            r#"SELECT bi."Id", v."Value" FROM "ItemValuesMap" m
               JOIN "ItemValues" v ON v."ItemValueId" = m."ItemValueId"
               JOIN "BaseItems" bi ON bi."Id" = m."ItemId"
               WHERE bi."Type" = ?1 AND v."Type" = 2
               ORDER BY bi."Id", v."Value""#,
        )
        .bind(crate::projection::PROGRAM_TYPE_NAME)
        .fetch_all(db.pool())
        .await
        .map_err(db_err)
    }

    /// Inserts `user_id`'s user data on the item `item_id_db` under the item's
    /// own key, as a channel's is stored: `row`'s favourite and rating, and
    /// `play_count` plays, the last at `last_played`, `played` or not.
    pub async fn seed_user_data(
        db: &Database,
        item_id_db: &str,
        user_id: &str,
        row: &ChannelUserDataRow,
        (play_count, played, last_played): (i32, bool, Option<&str>),
    ) -> Result<(), ServiceError> {
        sqlx::query(
            r#"INSERT INTO "UserData"
               ("ItemId","UserId","CustomDataKey","IsFavorite","Rating","PlayCount",
                "PlaybackPositionTicks","Played","LastPlayedDate")
               VALUES (?1, ?2, lower(?1), ?3, ?4, ?5, 0, ?6, ?7)"#,
        )
        .bind(item_id_db)
        .bind(user_id)
        .bind(row.is_favorite)
        .bind(row.rating)
        .bind(play_count)
        .bind(played)
        .bind(last_played)
        .execute(db.writer())
        .await
        .map_err(db_err)?;
        Ok(())
    }

    /// Marks an item favourite for a user, the way the playstate path stores it.
    pub async fn seed_favorite(
        db: &Database,
        item_id_db: &str,
        user_id: &str,
    ) -> Result<(), ServiceError> {
        sqlx::query(
            r#"INSERT INTO "UserData"
               ("ItemId","UserId","CustomDataKey","IsFavorite","PlayCount",
                "PlaybackPositionTicks","Played")
               VALUES (?1, ?2, lower(?1), 1, 0, 0, 0)"#,
        )
        .bind(item_id_db)
        .bind(user_id)
        .execute(db.writer())
        .await
        .map_err(db_err)?;
        Ok(())
    }

    /// The item holding `user_id`'s favourite row keyed `key`, if any: the
    /// channel itself, or the deletion placeholder a removed channel's rows
    /// are parked on.
    pub async fn favorite_holder(
        db: &Database,
        user_id: &str,
        key: &str,
    ) -> Result<Option<String>, ServiceError> {
        sqlx::query_scalar(
            r#"SELECT "ItemId" FROM "UserData"
               WHERE "UserId" = ?1 AND "CustomDataKey" = ?2 AND "IsFavorite" = 1"#,
        )
        .bind(user_id)
        .bind(key)
        .fetch_optional(db.pool())
        .await
        .map_err(db_err)
    }

    /// Pins every channel's `DateCreated` to a sentinel value.
    pub async fn pin_channel_dates(db: &Database, value: &str) -> Result<(), ServiceError> {
        sqlx::query(r#"UPDATE "FerrofinLiveTvChannels" SET "DateCreated" = ?1"#)
            .bind(value)
            .execute(db.writer())
            .await
            .map_err(db_err)?;
        Ok(())
    }

    /// Pins every airing's `DateCreated` to a sentinel value, or to NULL (an
    /// airing stored before the column existed).
    pub async fn pin_program_dates(db: &Database, value: Option<&str>) -> Result<(), ServiceError> {
        sqlx::query(r#"UPDATE "FerrofinLiveTvPrograms" SET "DateCreated" = ?1"#)
            .bind(value)
            .execute(db.writer())
            .await
            .map_err(db_err)?;
        Ok(())
    }

    /// Every stored airing as `(title, its channel's tvg-id, DateCreated)`,
    /// by title.
    pub async fn program_dates(
        db: &Database,
    ) -> Result<Vec<(String, String, Option<String>)>, ServiceError> {
        sqlx::query_as(
            r#"SELECT p."Title", c."TvgId", p."DateCreated"
               FROM "FerrofinLiveTvPrograms" p
               JOIN "FerrofinLiveTvChannels" c ON c."Id" = p."ChannelId"
               ORDER BY p."Title""#,
        )
        .fetch_all(db.pool())
        .await
        .map_err(db_err)
    }

    /// The rows `conn` has inserted, updated or deleted since it opened
    /// (`total_changes()`), so a test can tell what a statement wrote.
    pub async fn total_changes(conn: &mut sqlx::SqliteConnection) -> Result<i64, ServiceError> {
        sqlx::query_scalar("SELECT total_changes()")
            .fetch_one(conn)
            .await
            .map_err(db_err)
    }

    /// [`total_changes`] on a guide write's neutral transaction: `0` on
    /// PostgreSQL, which has no `total_changes()`.
    pub async fn transaction_total_changes(
        tx: &mut ferrofin_db::executor::DbTransaction,
    ) -> Result<i64, ServiceError> {
        match tx {
            ferrofin_db::executor::DbTransaction::Sqlite(tx) => total_changes(tx).await,
            ferrofin_db::executor::DbTransaction::Postgres(_) => Ok(0),
        }
    }

    /// Every channel's stored `DateCreated`.
    pub async fn channel_dates(db: &Database) -> Result<Vec<String>, ServiceError> {
        sqlx::query_scalar(r#"SELECT "DateCreated" FROM "FerrofinLiveTvChannels""#)
            .fetch_all(db.pool())
            .await
            .map_err(db_err)
    }

    /// Every channel's stored id, in lineup order.
    pub async fn channel_ids(db: &Database) -> Result<Vec<String>, ServiceError> {
        sqlx::query_scalar(r#"SELECT "Id" FROM "FerrofinLiveTvChannels" ORDER BY "SortIndex""#)
            .fetch_all(db.pool())
            .await
            .map_err(db_err)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use ferrofin_db::Database;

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
                "guide_{}_{}",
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

    /// One labelled observation, so the two backends can be compared.
    fn note(out: &mut Vec<String>, label: &str, value: impl std::fmt::Debug) {
        out.push(format!("{label}: {value:?}"));
    }

    const ONE: &str = "AAAAAAAA-1111-1111-1111-111111111111";
    const TWO: &str = "BBBBBBBB-2222-2222-2222-222222222222";
    const USER: &str = "CCCCCCCC-3333-3333-3333-333333333333";
    const CHANNEL_TYPE: &str = "MediaBrowser.Controller.LiveTv.LiveTvChannel";

    /// Runs one statement on `conn`.
    async fn exec(conn: &mut dyn DbExec, sql: &str) {
        conn.execute(&Sql::new(sql))
            .await
            .unwrap_or_else(|error| panic!("statement {sql}: {error:?}"));
    }

    /// Runs the ported functions against `db` and returns what each answered,
    /// one labelled line each, so the two backends can be compared.
    #[allow(clippy::too_many_lines)] // one linear scenario over the repository
    async fn exercise(db: &Database) -> Vec<String> {
        let mut out = Vec::new();
        let mut conn = db.acquire_writer().await.expect("writer");
        for table in [
            "FerrofinLiveTvPrograms",
            "UserData",
            "ItemValuesMap",
            "ItemValues",
            "FerrofinLiveTvChannels",
            "FerrofinLiveTvTunerHosts",
            "FerrofinLiveTvListingProviders",
            "BaseItems",
            "Users",
        ] {
            exec(&mut conn, &format!("DELETE FROM \"{table}\"")).await;
        }

        // Two channels on one tuner; the second's tuner id differs in case.
        for (id, tuner, name, number, sort) in [
            (ONE, "tuner-a", "Alpha", Some("1"), 0),
            (TWO, "TUNER-A", "Beta", None, 1),
        ] {
            let mut sql = Sql::new(
                r#"INSERT INTO "FerrofinLiveTvChannels"
                   ("Id","TunerHostId","TvgId","Name","Number","ChannelType","StreamUrl",
                    "SortIndex","ExternalId","IsHd")
                   VALUES (?,?,?,?,?,?,?,?,?,?)"#,
            );
            sql.bind(Value::Text(id.to_owned()))
                .bind(Value::Text(tuner.to_owned()))
                .bind(Value::Text(format!("tvg-{name}")))
                .bind(Value::Text(name.to_owned()));
            match number {
                Some(number) => sql.bind(Value::Text(number.to_owned())),
                None => sql.bind_typed(Value::Null, "text"),
            };
            sql.bind(Value::Text("Tv".to_owned()))
                .bind(Value::Text(format!("http://tuner/{name}")))
                .bind(Value::Integer(sort))
                .bind(Value::Text(format!("external-{name}")))
                .bind_typed(Value::Null, "bigint");
            conn.execute(&sql).await.expect("channel");
        }

        // Their channel items, which the listing order reads.
        for (id, sort_name) in [(ONE, "Alpha sort"), (TWO, "Beta sort")] {
            let mut sql = Sql::new(
                r#"INSERT INTO "BaseItems"
                   ("Id","IsFolder","IsInMixedFolder","IsLocked","IsMovie","IsRepeat",
                    "IsSeries","IsVirtualItem","Type","Name","SortName")
                   VALUES (?, 1, 0, 0, 0, 0, 0, 1, ?, ?, ?)"#,
            );
            sql.bind(Value::Text(id.to_owned()))
                .bind(Value::Text(CHANNEL_TYPE.to_owned()))
                .bind(Value::Text(format!("item-{sort_name}")))
                .bind(Value::Text(sort_name.to_owned()));
            conn.execute(&sql).await.expect("channel item");
        }

        // Three airings: two on ONE (start-ordered), one on TWO.
        for (id, channel, start, title, kids) in [
            (
                "DDDDDDDD-4444-4444-4444-444444444444",
                ONE,
                "2026-01-02 10:00:00",
                "Later",
                1,
            ),
            (
                "EEEEEEEE-5555-5555-5555-555555555555",
                ONE,
                "2026-01-02 08:00:00",
                "Earlier",
                0,
            ),
            (
                "FFFFFFFF-6666-6666-6666-666666666666",
                TWO,
                "2026-01-02 09:00:00",
                "Other",
                0,
            ),
        ] {
            let mut sql = Sql::new(
                r#"INSERT INTO "FerrofinLiveTvPrograms"
                   ("Id","ChannelId","StartDate","EndDate","Title","IsKids")
                   VALUES (?,?,?,?,?,?)"#,
            );
            sql.bind(Value::Text(id.to_owned()))
                .bind(Value::Text(channel.to_owned()))
                .bind(Value::Text(start.to_owned()))
                .bind(Value::Text("2026-01-02 11:00:00".to_owned()))
                .bind(Value::Text(title.to_owned()))
                .bind(Value::Integer(kids));
            conn.execute(&sql).await.expect("program");
        }
        // The first airing's own item, and a tag value on it only.
        exec(
            &mut conn,
            r#"INSERT INTO "BaseItems"
            ("Id","IsFolder","IsInMixedFolder","IsLocked","IsMovie","IsRepeat",
             "IsSeries","IsVirtualItem","Type")
            VALUES ('DDDDDDDD-4444-4444-4444-444444444444', 0, 0, 0, 0, 0, 0, 1,
                    'MediaBrowser.Controller.LiveTv.LiveTvProgram')"#,
        )
        .await;
        exec(&mut conn, r#"INSERT INTO "ItemValues" ("ItemValueId","Type","Value","CleanValue") VALUES (1, 4, 'Kids', 'kids')"#).await;
        exec(&mut conn, r#"INSERT INTO "ItemValuesMap" ("ItemValueId","ItemId") VALUES (1, 'DDDDDDDD-4444-4444-4444-444444444444')"#).await;

        // A user and its channel user data, under the channel's lower-case key.
        exec(&mut conn, &format!(
            r#"INSERT INTO "Users"
               ("Id","AuthenticationProviderId","DisplayCollectionsView","DisplayMissingEpisodes",
                "EnableAutoLogin","EnableLocalPassword","EnableNextEpisodeAutoPlay",
                "EnableUserPreferenceAccess","HidePlayedInLatest","InternalId",
                "InvalidLoginAttemptCount","MaxActiveSessions","MustUpdatePassword",
                "PasswordResetProviderId","PlayDefaultAudioTrack","RememberAudioSelections",
                "RememberSubtitleSelections","RowVersion","SubtitleMode","SyncPlayAccess","Username","NormalizedUsername")
               VALUES ('{USER}', 'Default', 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 'Default', 0, 0, 0, 0, 0, 0, 'qa', 'QA')"#
        ))
        .await;
        let mut sql = Sql::new(
            r#"INSERT INTO "UserData"
               ("ItemId","UserId","CustomDataKey","IsFavorite","Likes","Rating","PlayCount",
                "PlaybackPositionTicks","Played")
               VALUES (?,?,lower(?),1,1,7.5,3,0,0)"#,
        );
        sql.bind(Value::Text(ONE.to_owned()))
            .bind(Value::Text(USER.to_owned()))
            .bind(Value::Text(ONE.to_owned()));
        conn.execute(&sql).await.expect("user data");

        // Tuner and listings configuration rows.
        exec(&mut conn, r#"INSERT INTO "FerrofinLiveTvTunerHosts" ("Id","Url","Type","Data") VALUES ('tuner-a','http://tuner','m3u','{}')"#).await;
        exec(&mut conn, r#"INSERT INTO "FerrofinLiveTvListingProviders" ("Id","Type","Path","Data") VALUES ('listings-a','xmltv','/guide.xml','{}')"#).await;
        drop(conn);

        // --- reads ----------------------------------------------------------
        let lineup = channel_rows(db, &LiveTvChannelQuery::default(), None, false)
            .await
            .expect("lineup");
        note(
            &mut out,
            "lineup",
            lineup
                .iter()
                .map(|row| (row.name.clone(), row.number.clone()))
                .collect::<Vec<_>>(),
        );

        let listing = listed_channel_rows(db, &LiveTvChannelQuery::default(), None, true, None)
            .await
            .expect("listing");
        note(
            &mut out,
            "listing",
            listing
                .iter()
                .map(|row| row.name.clone())
                .collect::<Vec<_>>(),
        );

        note(
            &mut out,
            "channel row",
            channel_row(db, Uuid::parse_str(ONE).expect("uuid"))
                .await
                .expect("channel row")
                .map(|row| (row.name, row.external_id)),
        );
        note(
            &mut out,
            "channels by ids",
            channel_rows_by_ids(
                db,
                &[
                    Uuid::parse_str(ONE).expect("uuid"),
                    Uuid::parse_str(TWO).expect("uuid"),
                    Uuid::nil(),
                ],
            )
            .await
            .expect("by ids")
            .into_iter()
            .map(|(id, row)| (id.to_string(), row.name))
            .collect::<std::collections::BTreeMap<_, _>>(),
        );

        note(
            &mut out,
            "channel programs",
            channel_program_rows(db, ONE)
                .await
                .expect("programs")
                .iter()
                .map(|row| row.title.clone())
                .collect::<Vec<_>>(),
        );
        note(
            &mut out,
            "programs by ids",
            program_rows_by_ids(
                db,
                &[
                    Uuid::parse_str("DDDDDDDD-4444-4444-4444-444444444444").expect("uuid"),
                    Uuid::parse_str("FFFFFFFF-6666-6666-6666-666666666666").expect("uuid"),
                ],
            )
            .await
            .expect("by ids")
            .into_iter()
            .map(|(id, row)| (id.to_string(), row.channel_name))
            .collect::<std::collections::BTreeMap<_, _>>(),
        );

        let user = Uuid::parse_str(USER).expect("uuid");
        note(
            &mut out,
            "user data",
            channel_user_data(db, user)
                .await
                .expect("user data")
                .into_iter()
                .map(|(id, row)| (id, row.is_favorite, row.rating))
                .collect::<Vec<_>>(),
        );
        note(
            &mut out,
            "recommendation data",
            channel_recommendation_data(db, user)
                .await
                .expect("recommendation data")
                .into_iter()
                .collect::<std::collections::BTreeMap<_, _>>(),
        );

        note(
            &mut out,
            "tuner lineup",
            tuner_lineup(db, "TUNER-A")
                .await
                .expect("lineup")
                .iter()
                .map(|row| (row.name.clone(), row.number.clone()))
                .collect::<Vec<_>>(),
        );
        note(
            &mut out,
            "all channel ids",
            all_channel_ids(db).await.expect("channel ids"),
        );
        note(
            &mut out,
            "all program ids",
            all_program_ids(db).await.expect("program ids"),
        );
        note(
            &mut out,
            "tagged",
            programs_with_tag_values(
                db,
                &[Uuid::parse_str("DDDDDDDD-4444-4444-4444-444444444444").expect("uuid")],
            )
            .await
            .expect("tagged")
            .len(),
        );

        note(
            &mut out,
            "existing tuner id",
            existing_config_id(db, TUNER_HOSTS_TABLE, "TUNER-A")
                .await
                .expect("existing"),
        );
        store_tuner_host(
            db,
            Some("tuner-a"),
            "TUNER-B",
            "http://renamed",
            "m3u",
            "{}",
        )
        .await
        .expect("store tuner");
        note(
            &mut out,
            "renamed tuner hosts",
            channel_rows(db, &LiveTvChannelQuery::default(), None, false)
                .await
                .expect("lineup")
                .len(),
        );
        store_listing_provider(db, None, "listings-b", "xmltv", "/other.xml", "{}")
            .await
            .expect("store listings");
        note(
            &mut out,
            "existing listings id",
            existing_config_id(db, LISTING_PROVIDERS_TABLE, "LISTINGS-B")
                .await
                .expect("existing"),
        );

        note(
            &mut out,
            "external id",
            channel_external_id(db, Uuid::parse_str(TWO).expect("uuid"))
                .await
                .expect("external"),
        );
        note(
            &mut out,
            "stream source",
            channel_stream_source(db, Uuid::parse_str(ONE).expect("uuid"))
                .await
                .expect("stream")
                .map(|(channel, tuner)| (channel.path, channel.is_hd, tuner)),
        );

        // --- deletes --------------------------------------------------------
        delete_programs(db, &["EEEEEEEE-5555-5555-5555-555555555555".to_owned()])
            .await
            .expect("delete programs");
        note(
            &mut out,
            "program ids after delete",
            all_program_ids(db).await.expect("program ids"),
        );
        delete_channels(db, &[TWO.to_owned()])
            .await
            .expect("delete channels");
        note(
            &mut out,
            "channel ids after delete",
            all_channel_ids(db).await.expect("channel ids"),
        );
        out
    }

    #[tokio::test]
    async fn guide_rows_round_trip_on_both_backends() {
        let sqlite = sqlite().await;
        let expected = exercise(&sqlite).await;
        assert!(
            expected.contains(&"tagged: 1".to_owned()),
            "the tag value is found: {expected:?}"
        );
        assert!(
            expected
                .iter()
                .any(|line| line.starts_with("tuner lineup:") && line.contains("Alpha")),
            "NOCASE matches the tuner id: {expected:?}"
        );

        let Some(test) = PostgresTest::new().await else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
            return;
        };
        let actual = exercise(&test.db).await;
        test.cleanup().await;
        assert_eq!(
            expected, actual,
            "the guide repository answers the same on both"
        );
    }
}
