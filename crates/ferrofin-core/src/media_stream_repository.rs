//! [`FerrofinMediaStreamRepository`] — the concrete [`MediaStreamRepository`] over
//! `ferrofin-db`.
//!
//! Port of `MediaStreamRepository`. Reads and writes the `MediaStreamInfos`
//! table (one row per stream on an item). In C# the repository maps between the
//! ~55-column entity and the domain `MediaStream`, expanding/reversing virtual
//! paths via `IServerApplicationHost` and localizing labels via
//! `ILocalizationManager`; both are DTO-layer concerns handled downstream, so the
//! trait here works directly on [`MediaStreamInfoEntity`] rows and neither
//! sibling manager is taken as a field.
//!
//! `SaveMediaStreams` in C# deletes then re-inserts the item's streams inside a
//! transaction; that replace-in-one-transaction shape is preserved. The
//! stored `StreamType` is an `INTEGER` discriminant, mapped from the wire
//! [`MediaStreamType`] via [`crate::db_error::media_stream_type_disc`].

use async_trait::async_trait;
use ferrofin_db::Database;
use ferrofin_db::backend::DbDialect;
use ferrofin_db::dialect::Sql;
use ferrofin_db::entities::base_items::MediaStreamInfoEntity;
use ferrofin_db::executor::{DbRow, ExecError};
use ferrofin_db::store::guid_to_db;
use ferrofin_db::transfer::Value;
use ferrofin_model::entities::MediaStreamType;
use uuid::Uuid;

use ferrofin_traits::error::ServiceError;
use ferrofin_traits::persistence::{MediaStreamQuery, MediaStreamRepository};

use crate::db_error::media_stream_type_disc;

/// The DTO builder's `HasSubtitles`/`HasLyrics` probe: the subset of `ids` that
/// carry at least one stream of the bound type. `?1` is the stream-type
/// discriminant, `?2..` the item ids.
///
/// The table's primary key is `(ItemId, StreamIndex)`, so this *looks* like a
/// per-id seek — but it is not one off the PK. `StreamType = ?1` is an equality
/// on the leading column of `IX_MediaStreamInfos_StreamType`, and SQLite scores
/// that cheaper than the `IN` list: the plan it picks unaided SCANS every
/// subtitle stream row in the library, tests `ItemId IN (…)` per row, and
/// builds a temp b-tree for the `DISTINCT` — a cost that grows with library
/// size, on a statement that fires on every list page carrying videos.
/// `FerrofinIX_MediaStreamInfos_ItemId_StreamType` (migration 0016) gives the
/// planner a leading-`ItemId` alternative that also covers the projection, and
/// `subtitle_probe_uses_the_item_id_index` pins that it stays chosen.
fn stream_type_probe_sql(ids: usize) -> String {
    let ph = ferrofin_db::numbered_placeholders(2..=ids + 1);
    format!(
        r#"SELECT DISTINCT "ItemId" FROM "MediaStreamInfos"
                   WHERE "StreamType" = ?1 AND "ItemId" IN ({ph})"#
    )
}

/// A neutral executor error as the service error the SQLite path always raised.
fn exec_err(error: ExecError) -> ServiceError {
    ServiceError::Db(error.into())
}

/// A nullable text column of a row.
fn optional_text(row: &DbRow, name: &str) -> Option<String> {
    row.text(name).map(str::to_owned)
}

/// A nullable integer column of a row.
fn optional_i64(row: &DbRow, name: &str) -> Option<i64> {
    row.integer(name)
}

/// A nullable real column of a row.
#[allow(clippy::cast_precision_loss)] // an integer stored in a REAL column reads back whole
fn optional_f64(row: &DbRow, name: &str) -> Option<f64> {
    match row.get(name) {
        Some(Value::Real(value)) => Some(*value),
        Some(Value::Integer(value)) => Some(*value as f64),
        _ => None,
    }
}

/// A nullable boolean stored as a `0`/`1` integer on both backends.
fn optional_flag(row: &DbRow, name: &str) -> Option<bool> {
    row.integer(name).map(|value| value != 0)
}

/// A NOT NULL boolean stored as a `0`/`1` integer on both backends.
fn flag(row: &DbRow, name: &str) -> bool {
    optional_flag(row, name).unwrap_or(false)
}

/// One [`MediaStreamInfoEntity`] row from a neutral row.
fn stream_row(row: &DbRow) -> Result<MediaStreamInfoEntity, ServiceError> {
    let missing = || ServiceError::Backend("a MediaStreamInfos row lost a column".to_owned());
    Ok(MediaStreamInfoEntity {
        item_id: row.text("ItemId").ok_or_else(missing)?.to_owned(),
        stream_index: row.integer("StreamIndex").ok_or_else(missing)?,
        aspect_ratio: optional_text(row, "AspectRatio"),
        average_frame_rate: optional_f64(row, "AverageFrameRate"),
        bit_depth: optional_i64(row, "BitDepth"),
        bit_rate: optional_i64(row, "BitRate"),
        bl_present_flag: optional_flag(row, "BlPresentFlag"),
        channel_layout: optional_text(row, "ChannelLayout"),
        channels: optional_i64(row, "Channels"),
        codec: optional_text(row, "Codec"),
        codec_tag: optional_text(row, "CodecTag"),
        codec_time_base: optional_text(row, "CodecTimeBase"),
        color_primaries: optional_text(row, "ColorPrimaries"),
        color_space: optional_text(row, "ColorSpace"),
        color_transfer: optional_text(row, "ColorTransfer"),
        comment: optional_text(row, "Comment"),
        dv_bl_signal_compatibility_id: optional_i64(row, "DvBlSignalCompatibilityId"),
        dv_level: optional_i64(row, "DvLevel"),
        dv_profile: optional_i64(row, "DvProfile"),
        dv_version_major: optional_i64(row, "DvVersionMajor"),
        dv_version_minor: optional_i64(row, "DvVersionMinor"),
        el_present_flag: optional_flag(row, "ElPresentFlag"),
        hdr10_plus_present_flag: optional_flag(row, "Hdr10PlusPresentFlag"),
        height: optional_i64(row, "Height"),
        is_anamorphic: optional_flag(row, "IsAnamorphic"),
        is_avc: optional_flag(row, "IsAvc"),
        is_default: flag(row, "IsDefault"),
        is_external: flag(row, "IsExternal"),
        is_forced: flag(row, "IsForced"),
        is_hearing_impaired: optional_flag(row, "IsHearingImpaired"),
        is_interlaced: optional_flag(row, "IsInterlaced"),
        is_original: flag(row, "IsOriginal"),
        key_frames: optional_text(row, "KeyFrames"),
        language: optional_text(row, "Language"),
        level: optional_f64(row, "Level"),
        nal_length_size: optional_text(row, "NalLengthSize"),
        path: optional_text(row, "Path"),
        pixel_format: optional_text(row, "PixelFormat"),
        profile: optional_text(row, "Profile"),
        real_frame_rate: optional_f64(row, "RealFrameRate"),
        ref_frames: optional_i64(row, "RefFrames"),
        rotation: optional_i64(row, "Rotation"),
        rpu_present_flag: optional_flag(row, "RpuPresentFlag"),
        sample_rate: optional_i64(row, "SampleRate"),
        stream_type: i32::try_from(row.integer("StreamType").ok_or_else(missing)?)
            .map_err(|_| missing())?,
        time_base: optional_text(row, "TimeBase"),
        title: optional_text(row, "Title"),
        width: optional_i64(row, "Width"),
    })
}

/// Binds a nullable text value, naming its type on PostgreSQL.
fn bind_text(sql: &mut Sql, value: Option<&str>) {
    match value {
        Some(value) => sql.bind(Value::Text(value.to_owned())),
        None => sql.bind_typed(Value::Null, "text"),
    };
}

/// Binds a nullable integer value, naming its type on PostgreSQL.
fn bind_i64(sql: &mut Sql, value: Option<i64>) {
    match value {
        Some(value) => sql.bind(Value::Integer(value)),
        None => sql.bind_typed(Value::Null, "bigint"),
    };
}

/// Binds a nullable real value, naming its type on PostgreSQL.
fn bind_f64(sql: &mut Sql, value: Option<f64>) {
    match value {
        Some(value) => sql.bind(Value::Real(value)),
        None => sql.bind_typed(Value::Null, "double precision"),
    };
}

/// Binds a nullable boolean, stored as a `0`/`1` integer on both backends.
fn bind_flag(sql: &mut Sql, value: Option<bool>) {
    match value {
        Some(value) => sql.bind(Value::Integer(i64::from(value))),
        None => sql.bind_typed(Value::Null, "bigint"),
    };
}

/// The concrete media-stream repository.
#[derive(Clone)]
pub struct FerrofinMediaStreamRepository {
    db: Database,
    /// The virtual-path pair a stream's `Path` is stored and read with
    /// (`MediaStreamRepository.GetPathToSave` / `RestorePath`): the identity
    /// (unit tests) stores and reads it as given.
    virtual_paths: crate::virtual_paths::VirtualPathExpander,
}

impl std::fmt::Debug for FerrofinMediaStreamRepository {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FerrofinMediaStreamRepository")
            .finish_non_exhaustive()
    }
}

impl FerrofinMediaStreamRepository {
    /// Creates a media-stream repository over the given database.
    #[must_use]
    pub fn new(db: Database) -> Self {
        Self {
            db,
            virtual_paths: crate::virtual_paths::VirtualPathExpander::identity(),
        }
    }

    /// Wires the virtual-path tokens: a stream file in this server's data or
    /// metadata directory (a downloaded subtitle, a recording's sidecar) is
    /// stored as `%AppDataPath%/…` or `%MetadataPath%/…` and expanded on every
    /// read, as upstream's `MediaStreamRepository` does (`:69-87,209`).
    #[must_use]
    pub fn with_virtual_paths(
        mut self,
        virtual_paths: crate::virtual_paths::VirtualPathExpander,
    ) -> Self {
        self.virtual_paths = virtual_paths;
        self
    }

    /// `RestorePath`: the row's stored `Path` expanded to this server's
    /// directories.
    fn restore_path(&self, mut row: MediaStreamInfoEntity) -> MediaStreamInfoEntity {
        self.virtual_paths.expand_in_place(&mut row.path);
        row
    }

    /// The subset of `item_ids` carrying at least one stream of `stream_type`.
    ///
    /// Shared by the `HasSubtitles` and `HasLyrics` probes, which differ only in
    /// the discriminant they bind and both fire on every list page — one place
    /// to keep the chunking and the index-friendly statement.
    async fn item_ids_with_stream_type(
        &self,
        stream_type: MediaStreamType,
        item_ids: &[Uuid],
    ) -> Result<Vec<Uuid>, ServiceError> {
        let mut matching = Vec::new();
        let mut connection = self.db.acquire().await.map_err(exec_err)?;
        for chunk in ferrofin_db::padded_in_chunks(item_ids) {
            let mut sql = Sql::new(stream_type_probe_sql(chunk.len()));
            sql.bind(Value::Integer(i64::from(media_stream_type_disc(
                stream_type,
            ))));
            for id in chunk {
                sql.bind(Value::Text(guid_to_db(*id)));
            }
            for row in connection.fetch_all(&sql).await.map_err(exec_err)? {
                if let Some(id) = row
                    .text("ItemId")
                    .and_then(|text| Uuid::parse_str(text).ok())
                {
                    matching.push(id);
                }
            }
        }
        Ok(matching)
    }
}

/// The full ordered column list of `MediaStreamInfos`, shared by the insert
/// statement and its `VALUES` placeholder list so the two never drift.
const STREAM_COLUMNS: &str = r#"
    "ItemId", "StreamIndex", "AspectRatio", "AverageFrameRate", "BitDepth",
    "BitRate", "BlPresentFlag", "ChannelLayout", "Channels", "Codec", "CodecTag",
    "CodecTimeBase", "ColorPrimaries", "ColorSpace", "ColorTransfer", "Comment",
    "DvBlSignalCompatibilityId", "DvLevel", "DvProfile", "DvVersionMajor",
    "DvVersionMinor", "ElPresentFlag", "Hdr10PlusPresentFlag", "Height",
    "IsAnamorphic", "IsAvc", "IsDefault", "IsExternal", "IsForced",
    "IsHearingImpaired", "IsInterlaced", "IsOriginal", "KeyFrames", "Language",
    "Level", "NalLengthSize", "Path", "PixelFormat", "Profile", "RealFrameRate",
    "RefFrames", "Rotation", "RpuPresentFlag", "SampleRate", "StreamType",
    "TimeBase", "Title", "Width"
"#;

#[async_trait]
impl MediaStreamRepository for FerrofinMediaStreamRepository {
    async fn get_media_streams(
        &self,
        filter: &MediaStreamQuery,
    ) -> Result<Vec<MediaStreamInfoEntity>, ServiceError> {
        let mut sql = Sql::new(r#"SELECT * FROM "MediaStreamInfos" WHERE "ItemId" = ?"#);
        sql.bind(Value::Text(guid_to_db(filter.item_id)));
        if filter.index.is_some() {
            sql.push(r#" AND "StreamIndex" = ?"#);
        }
        if filter.stream_type.is_some() {
            sql.push(r#" AND "StreamType" = ?"#);
        }
        sql.push(r#" ORDER BY "StreamIndex""#);
        if let Some(index) = filter.index {
            sql.bind(Value::Integer(i64::from(index)));
        }
        if let Some(stream_type) = filter.stream_type {
            sql.bind(Value::Integer(i64::from(media_stream_type_disc(
                stream_type,
            ))));
        }
        let mut connection = self.db.acquire().await.map_err(exec_err)?;
        let rows = connection.fetch_all(&sql).await.map_err(exec_err)?;
        rows.iter()
            .map(stream_row)
            .map(|row| row.map(|row| self.restore_path(row)))
            .collect()
    }

    async fn get_media_streams_batch(
        &self,
        item_ids: &[Uuid],
    ) -> Result<std::collections::HashMap<Uuid, Vec<MediaStreamInfoEntity>>, ServiceError> {
        let mut map: std::collections::HashMap<Uuid, Vec<MediaStreamInfoEntity>> =
            std::collections::HashMap::with_capacity(item_ids.len());
        if item_ids.is_empty() {
            return Ok(map);
        }
        // One query for the whole page; rows arrive in per-item StreamIndex order.
        let mut connection = self.db.acquire().await.map_err(exec_err)?;
        for chunk in ferrofin_db::padded_in_chunks(item_ids) {
            let ph = ferrofin_db::numbered_placeholders(1..=chunk.len());
            let mut sql = Sql::new(format!(
                r#"SELECT * FROM "MediaStreamInfos" WHERE "ItemId" IN ({ph})
                   ORDER BY "ItemId", "StreamIndex""#
            ));
            for id in chunk {
                sql.bind(Value::Text(guid_to_db(*id)));
            }
            for row in connection.fetch_all(&sql).await.map_err(exec_err)? {
                let row = stream_row(&row)?;
                if let Ok(id) = Uuid::parse_str(&row.item_id) {
                    map.entry(id).or_default().push(self.restore_path(row));
                }
            }
        }
        Ok(map)
    }

    async fn sync_has_subtitles(&self, item_id: Uuid) -> Result<(), ServiceError> {
        let id = guid_to_db(item_id);
        let mut connection = self.db.acquire_writer().await.map_err(exec_err)?;
        // The JSON functions read `Data` only once it is known valid JSON:
        // they raise on malformed input, which would fail the statement. On
        // PostgreSQL `pg_input_is_valid` is that guard, `jsonb_set` the set,
        // and the null-safe `IS NOT` is `IS DISTINCT FROM`.
        let text = match connection.dialect() {
            DbDialect::Sqlite => {
                r#"UPDATE "BaseItems"
               SET "Data" = json_set(coalesce(nullif("Data", ''), '{}'), '$.HasSubtitles',
                   json(CASE WHEN EXISTS (SELECT 1 FROM "MediaStreamInfos"
                                          WHERE "ItemId" = ?1 AND "StreamType" = ?2)
                        THEN 'true' ELSE 'false' END))
               WHERE "Id" = ?1
                 AND CASE WHEN json_valid(coalesce(nullif("Data", ''), '{}'))
                     THEN json_type(coalesce(nullif("Data", ''), '{}')) = 'object'
                          AND json_extract(coalesce(nullif("Data", ''), '{}'), '$.HasSubtitles')
                              IS NOT EXISTS (SELECT 1 FROM "MediaStreamInfos"
                                             WHERE "ItemId" = ?1 AND "StreamType" = ?2)
                     ELSE 0 END"#
            }
            DbDialect::Postgres => {
                r#"UPDATE "BaseItems"
               SET "Data" = jsonb_set(coalesce(nullif("Data", ''), '{}')::jsonb, '{HasSubtitles}',
                   to_jsonb(EXISTS (SELECT 1 FROM "MediaStreamInfos"
                                    WHERE "ItemId" = ?1 AND "StreamType" = ?2)))::text
               WHERE "Id" = ?1
                 AND CASE WHEN pg_input_is_valid(coalesce(nullif("Data", ''), '{}'), 'jsonb')
                     THEN jsonb_typeof(coalesce(nullif("Data", ''), '{}')::jsonb) = 'object'
                          AND (coalesce(nullif("Data", ''), '{}')::jsonb -> 'HasSubtitles')
                              IS DISTINCT FROM to_jsonb(EXISTS (SELECT 1 FROM "MediaStreamInfos"
                                             WHERE "ItemId" = ?1 AND "StreamType" = ?2))
                     ELSE false END"#
            }
        };
        let mut sql = Sql::new(text);
        sql.bind(Value::Text(id.clone()));
        sql.bind(Value::Integer(i64::from(media_stream_type_disc(
            MediaStreamType::Subtitle,
        ))));
        let written = connection.execute(&sql).await.map_err(exec_err)?;
        if written > 0 {
            self.db.note_items_written([id.as_str()]);
        }
        Ok(())
    }

    async fn get_item_ids_with_subtitles(
        &self,
        item_ids: &[Uuid],
    ) -> Result<Vec<Uuid>, ServiceError> {
        // Ids-only page query for the DTO builder's `HasSubtitles` — no stream
        // rows materialize. See [`stream_type_probe_sql`] for why the index it
        // resolves off is `FerrofinIX_MediaStreamInfos_ItemId_StreamType` and
        // not the table's primary key.
        self.item_ids_with_stream_type(MediaStreamType::Subtitle, item_ids)
            .await
    }

    async fn get_item_ids_with_lyrics(&self, item_ids: &[Uuid]) -> Result<Vec<Uuid>, ServiceError> {
        // Same ids-only shape as the subtitle probe, off the same index — the
        // DTO builder needs `HasLyrics` on every Audio row and must not
        // materialize stream rows to get it.
        self.item_ids_with_stream_type(MediaStreamType::Lyric, item_ids)
            .await
    }

    async fn get_media_stream_languages(
        &self,
        stream_type: MediaStreamType,
    ) -> Result<Vec<String>, ServiceError> {
        // Distinct language codes for streams of this type across the library,
        // "und" (undetermined) standing in for a missing/empty language (C#).
        let mut sql = Sql::new(
            r#"SELECT DISTINCT CASE WHEN "Language" IS NULL OR "Language" = ''
                 THEN 'und' ELSE "Language" END
               FROM "MediaStreamInfos" WHERE "StreamType" = ?1"#,
        );
        sql.bind(Value::Integer(i64::from(media_stream_type_disc(
            stream_type,
        ))));
        let mut connection = self.db.acquire().await.map_err(exec_err)?;
        let rows = connection.fetch_all(&sql).await.map_err(exec_err)?;
        // The CASE expression's column name is not stable across backends.
        Ok(rows
            .iter()
            .filter_map(|row| match row.at(0) {
                Some(Value::Text(text)) => Some(text.clone()),
                _ => None,
            })
            .collect())
    }

    async fn save_media_streams(
        &self,
        item_id: Uuid,
        streams: &[MediaStreamInfoEntity],
    ) -> Result<(), ServiceError> {
        let item_id_db = guid_to_db(item_id);
        let mut tx = self.db.begin().await.map_err(exec_err)?;
        let mut delete = Sql::new(r#"DELETE FROM "MediaStreamInfos" WHERE "ItemId" = ?1"#);
        delete.bind(Value::Text(item_id_db.clone()));
        tx.execute(&delete).await.map_err(exec_err)?;
        // Many rows per statement (gl-1181): a scan saves every item's
        // streams, one awaited statement per stream otherwise.
        let columns = STREAM_COLUMNS.split(',').count();
        for chunk in
            ferrofin_db::power_of_two_chunks(streams, ferrofin_db::BATCH_BIND_CHUNK / columns)
        {
            let mut sql = Sql::new(format!(
                r#"INSERT INTO "MediaStreamInfos" ({STREAM_COLUMNS}) VALUES {}"#,
                ferrofin_db::values_rows(chunk.len(), columns)
            ));
            for s in chunk {
                sql.bind(Value::Text(item_id_db.clone()));
                sql.bind(Value::Integer(s.stream_index));
                bind_text(&mut sql, s.aspect_ratio.as_deref());
                bind_f64(&mut sql, s.average_frame_rate);
                bind_i64(&mut sql, s.bit_depth);
                bind_i64(&mut sql, s.bit_rate);
                bind_flag(&mut sql, s.bl_present_flag);
                bind_text(&mut sql, s.channel_layout.as_deref());
                bind_i64(&mut sql, s.channels);
                bind_text(&mut sql, s.codec.as_deref());
                bind_text(&mut sql, s.codec_tag.as_deref());
                bind_text(&mut sql, s.codec_time_base.as_deref());
                bind_text(&mut sql, s.color_primaries.as_deref());
                bind_text(&mut sql, s.color_space.as_deref());
                bind_text(&mut sql, s.color_transfer.as_deref());
                bind_text(&mut sql, s.comment.as_deref());
                bind_i64(&mut sql, s.dv_bl_signal_compatibility_id);
                bind_i64(&mut sql, s.dv_level);
                bind_i64(&mut sql, s.dv_profile);
                bind_i64(&mut sql, s.dv_version_major);
                bind_i64(&mut sql, s.dv_version_minor);
                bind_flag(&mut sql, s.el_present_flag);
                bind_flag(&mut sql, s.hdr10_plus_present_flag);
                bind_i64(&mut sql, s.height);
                bind_flag(&mut sql, s.is_anamorphic);
                bind_flag(&mut sql, s.is_avc);
                bind_flag(&mut sql, Some(s.is_default));
                bind_flag(&mut sql, Some(s.is_external));
                bind_flag(&mut sql, Some(s.is_forced));
                bind_flag(&mut sql, s.is_hearing_impaired);
                bind_flag(&mut sql, s.is_interlaced);
                bind_flag(&mut sql, Some(s.is_original));
                bind_text(&mut sql, s.key_frames.as_deref());
                bind_text(&mut sql, s.language.as_deref());
                bind_f64(&mut sql, s.level);
                bind_text(&mut sql, s.nal_length_size.as_deref());
                let path = s
                    .path
                    .as_deref()
                    .map(|path| self.virtual_paths.reverse(path));
                bind_text(&mut sql, path.as_deref());
                bind_text(&mut sql, s.pixel_format.as_deref());
                bind_text(&mut sql, s.profile.as_deref());
                bind_f64(&mut sql, s.real_frame_rate);
                bind_i64(&mut sql, s.ref_frames);
                bind_i64(&mut sql, s.rotation);
                bind_flag(&mut sql, s.rpu_present_flag);
                bind_i64(&mut sql, s.sample_rate);
                sql.bind(Value::Integer(i64::from(s.stream_type)));
                bind_text(&mut sql, s.time_base.as_deref());
                bind_text(&mut sql, s.title.as_deref());
                bind_i64(&mut sql, s.width);
            }
            tx.execute(&sql).await.map_err(exec_err)?;
        }
        tx.commit().await.map_err(exec_err)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::FerrofinMediaStreamRepository;
    use crate::postgres_backend_tests::PostgresTest;
    use crate::test_support::{seed_item, test_db};
    use ferrofin_db::Database;
    use ferrofin_db::dialect::Sql;
    use ferrofin_db::entities::base_items::MediaStreamInfoEntity;
    use ferrofin_db::transfer::Value;
    use ferrofin_model::data::BaseItemKind;
    use ferrofin_model::entities::MediaStreamType;
    use ferrofin_traits::persistence::{MediaStreamQuery, MediaStreamRepository};
    use uuid::Uuid;

    /// `sync_has_subtitles` stores `Data.HasSubtitles` from the item's rows in
    /// one statement: a `NULL` or empty blob becomes an object holding it, a
    /// missing, `null` or disagreeing key is written, and an agreeing key or a
    /// blob that is no JSON object is left as it was, byte for byte.
    #[rstest::rstest]
    #[case::null(None, true, Some(r#"{"HasSubtitles":true}"#))]
    #[case::empty(Some(""), false, Some(r#"{"HasSubtitles":false}"#))]
    #[case::missing(Some(r#"{"A":1}"#), false, Some(r#"{"A":1,"HasSubtitles":false}"#))]
    #[case::null_value(
        Some(r#"{"HasSubtitles":null}"#),
        true,
        Some(r#"{"HasSubtitles":true}"#)
    )]
    #[case::disagrees(
        Some(r#"{"HasSubtitles":true,"A":1}"#),
        false,
        Some(r#"{"HasSubtitles":false,"A":1}"#)
    )]
    #[case::agrees(
        Some(r#"{"HasSubtitles": true, "A" : 1}"#),
        true,
        Some(r#"{"HasSubtitles": true, "A" : 1}"#)
    )]
    #[case::invalid(Some("not json"), true, Some("not json"))]
    #[case::array(Some("[1]"), true, Some("[1]"))]
    #[tokio::test]
    async fn sync_has_subtitles_stores_the_flag_the_rows_hold(
        #[case] data: Option<&str>,
        #[case] subtitle: bool,
        #[case] expected: Option<&str>,
    ) {
        let db = test_db().await;
        let id = Uuid::new_v4();
        seed_item(&db, id, BaseItemKind::Movie).await;
        sqlx::query(r#"UPDATE "BaseItems" SET "Data" = ?2 WHERE "Id" = ?1"#)
            .bind(ferrofin_db::store::guid_to_db(id))
            .bind(data)
            .execute(db.writer())
            .await
            .expect("seed data");
        let repo = FerrofinMediaStreamRepository::new(db.clone());
        let mut rows = vec![stream(0, 1, None)];
        if subtitle {
            rows.push(stream(1, 2, Some("eng")));
        }
        repo.save_media_streams(id, &rows).await.expect("rows");

        repo.sync_has_subtitles(id).await.expect("sync");

        let stored: Option<String> =
            sqlx::query_scalar(r#"SELECT "Data" FROM "BaseItems" WHERE "Id" = ?1"#)
                .bind(ferrofin_db::store::guid_to_db(id))
                .fetch_one(db.pool())
                .await
                .expect("data");
        assert_eq!(stored.as_deref(), expected);
    }

    /// No row, nothing to write, and no error.
    #[tokio::test]
    async fn sync_has_subtitles_without_a_row_writes_nothing() {
        FerrofinMediaStreamRepository::new(test_db().await)
            .sync_has_subtitles(Uuid::new_v4())
            .await
            .expect("sync");
    }

    fn stream(index: i64, stream_type: i32, language: Option<&str>) -> MediaStreamInfoEntity {
        MediaStreamInfoEntity {
            item_id: String::new(),
            stream_index: index,
            aspect_ratio: None,
            average_frame_rate: None,
            bit_depth: None,
            bit_rate: None,
            bl_present_flag: None,
            channel_layout: None,
            channels: None,
            codec: Some("h264".to_owned()),
            codec_tag: None,
            codec_time_base: None,
            color_primaries: None,
            color_space: None,
            color_transfer: None,
            comment: None,
            dv_bl_signal_compatibility_id: None,
            dv_level: None,
            dv_profile: None,
            dv_version_major: None,
            dv_version_minor: None,
            el_present_flag: None,
            hdr10_plus_present_flag: None,
            height: None,
            is_anamorphic: None,
            is_avc: None,
            is_default: false,
            is_external: false,
            is_forced: false,
            is_hearing_impaired: None,
            is_interlaced: None,
            is_original: false,
            key_frames: None,
            language: language.map(str::to_owned),
            level: None,
            nal_length_size: None,
            path: None,
            pixel_format: None,
            profile: None,
            real_frame_rate: None,
            ref_frames: None,
            rotation: None,
            rpu_present_flag: None,
            sample_rate: None,
            stream_type,
            time_base: None,
            title: None,
            width: None,
        }
    }

    /// gl-1581: a stream file in the metadata directory (a downloaded
    /// subtitle) is stored `%MetadataPath%/…`, as upstream's
    /// `MediaStreamRepository` writes it (`GetPathToSave`), and every read
    /// gives the resolved path back (`RestorePath`), the batch read included.
    #[tokio::test]
    async fn a_stream_path_is_stored_tokenised_and_read_back_resolved() {
        let db = test_db().await;
        let item = Uuid::new_v4();
        seed_item(&db, item, BaseItemKind::Movie).await;
        let root = tempfile::tempdir().expect("tempdir");
        let paths = crate::app_paths::test_paths(root.path());
        let metadata =
            ferrofin_traits::system::ServerApplicationPaths::internal_metadata_path(&*paths);
        let repo = FerrofinMediaStreamRepository::new(db.clone()).with_virtual_paths(
            crate::virtual_paths::VirtualPathExpander::from_paths(std::sync::Arc::clone(&paths)),
        );
        let resolved = format!("{metadata}/library/ab/abcd/movie.en.srt");
        let mut subtitle = stream(0, 2, Some("eng"));
        subtitle.path = Some(resolved.clone());
        repo.save_media_streams(item, std::slice::from_ref(&subtitle))
            .await
            .expect("save");

        let stored: Option<String> =
            sqlx::query_scalar(r#"SELECT "Path" FROM "MediaStreamInfos" WHERE "ItemId" = ?1"#)
                .bind(ferrofin_db::store::guid_to_db(item))
                .fetch_one(db.pool())
                .await
                .expect("row");
        assert_eq!(
            stored.as_deref(),
            Some("%MetadataPath%/library/ab/abcd/movie.en.srt")
        );
        let one = repo
            .get_media_streams(&MediaStreamQuery {
                item_id: item,
                stream_type: None,
                index: None,
            })
            .await
            .expect("read");
        assert_eq!(one[0].path.as_deref(), Some(resolved.as_str()));
        let batch = repo.get_media_streams_batch(&[item]).await.expect("batch");
        assert_eq!(batch[&item][0].path.as_deref(), Some(resolved.as_str()));
    }

    /// More streams than one statement's rows are saved whole, each with its
    /// own values (gl-1181).
    #[tokio::test]
    async fn many_streams_are_saved_whole_and_in_order() {
        let db = test_db().await;
        let item = Uuid::new_v4();
        seed_item(&db, item, BaseItemKind::Movie).await;
        let repo = FerrofinMediaStreamRepository::new(db);
        let languages: Vec<String> = Vec::from_fn(25, |i| format!("l{i:02}"));
        let streams: Vec<MediaStreamInfoEntity> = Vec::from_fn(25, |i| {
            stream(i64::try_from(i).expect("index"), 2, Some(&languages[i]))
        });
        repo.save_media_streams(item, &streams).await.expect("save");
        let got: Vec<(i64, Option<String>)> = repo
            .get_media_streams(&MediaStreamQuery {
                item_id: item,
                stream_type: None,
                index: None,
            })
            .await
            .expect("all")
            .into_iter()
            .map(|s| (s.stream_index, s.language))
            .collect();
        let expected: Vec<(i64, Option<String>)> =
            (0..25).zip(languages.into_iter().map(Some)).collect();
        assert_eq!(got, expected);
    }

    #[tokio::test]
    async fn save_filter_and_languages() {
        let db = test_db().await;
        let item = Uuid::new_v4();
        seed_item(&db, item, BaseItemKind::Movie).await;
        let repo = FerrofinMediaStreamRepository::new(db);

        // index 0 = video, index 1 = audio (eng), index 2 = subtitle (no lang).
        repo.save_media_streams(
            item,
            &[
                stream(0, 1, None),
                stream(1, 0, Some("eng")),
                stream(2, 2, None),
            ],
        )
        .await
        .expect("save");

        let all = repo
            .get_media_streams(&MediaStreamQuery {
                item_id: item,
                stream_type: None,
                index: None,
            })
            .await
            .expect("all");
        assert_eq!(all.len(), 3);
        assert_eq!(all[0].stream_index, 0);

        let audio = repo
            .get_media_streams(&MediaStreamQuery {
                item_id: item,
                stream_type: Some(MediaStreamType::Audio),
                index: None,
            })
            .await
            .expect("audio");
        assert_eq!(audio.len(), 1);
        assert_eq!(audio[0].language.as_deref(), Some("eng"));

        let sub_langs = repo
            .get_media_stream_languages(MediaStreamType::Subtitle)
            .await
            .expect("langs");
        assert_eq!(sub_langs, vec!["und".to_owned()]);
    }

    /// A probe that saw `disposition.original = 1` lands as `IsOriginal = 1`
    /// on the row (12.0's `NOT NULL DEFAULT 0` column) and reads back `true`;
    /// the model → entity conversion the scan uses carries it across.
    #[tokio::test]
    async fn is_original_round_trips_through_the_row() {
        let db = test_db().await;
        let item = Uuid::new_v4();
        seed_item(&db, item, BaseItemKind::Movie).await;
        let repo = FerrofinMediaStreamRepository::new(db.clone());

        let probed = ferrofin_model::entities_media::MediaStream {
            index: 1,
            stream_type: MediaStreamType::Audio,
            is_original: true,
            ..Default::default()
        };
        let original = crate::media_source_manager::stream_dto_to_entity(
            &ferrofin_db::store::guid_to_db(item),
            &probed,
        );
        assert!(original.is_original);
        repo.save_media_streams(item, &[stream(0, 1, None), original])
            .await
            .expect("save");

        let rows = repo
            .get_media_streams(&MediaStreamQuery {
                item_id: item,
                stream_type: None,
                index: None,
            })
            .await
            .expect("rows");
        assert_eq!(
            rows.iter().map(|s| s.is_original).collect::<Vec<_>>(),
            [false, true]
        );
        let stored: Vec<i64> = sqlx::query_scalar(
            r#"SELECT "IsOriginal" FROM "MediaStreamInfos" WHERE "ItemId" = ?1 ORDER BY "StreamIndex""#,
        )
        .bind(ferrofin_db::store::guid_to_db(item))
        .fetch_all(db.pool())
        .await
        .expect("column");
        assert_eq!(stored, [0, 1]);
        // And back into the DTO the playback path builds from the row.
        assert!(crate::media_source_manager::stream_to_dto(rows[1].clone()).is_original);
    }

    /// The `HasSubtitles` probe must seek by `ItemId`, never scan the library's
    /// subtitle streams by `StreamType`. Without
    /// `FerrofinIX_MediaStreamInfos_ItemId_StreamType` SQLite picks
    /// `IX_MediaStreamInfos_StreamType` and walks every subtitle row (4,169 of
    /// 9,368 on the bench library) plus a temp b-tree for the `DISTINCT`:
    /// 710 µs vs 33 µs for a 50-id page, on a statement that fires on every
    /// list page carrying videos. Pinned here against the real migrated schema,
    /// at every length a padded list takes: the planner weighs the `IN` list's
    /// length against the `StreamType` equality (gl-1243).
    #[tokio::test]
    async fn subtitle_probe_uses_the_item_id_index() {
        let db = test_db().await;
        for n in (1..=ferrofin_db::PADDED_LIST_MAX.ilog2()).map(|k| 1_usize << k) {
            let sql = super::stream_type_probe_sql(n);
            let explain = format!("EXPLAIN QUERY PLAN {sql}");
            let mut query =
                sqlx::query_as::<_, (i64, i64, i64, String)>(sqlx::AssertSqlSafe(explain));
            for _ in 0..=n {
                query = query.bind("x");
            }
            let plan: Vec<String> = query
                .fetch_all(db.pool())
                .await
                .expect("explain query plan")
                .into_iter()
                .map(|(_, _, _, detail)| detail)
                .collect();

            assert!(
                plan.iter().any(|s| s.contains("ItemId=?")),
                "{n} ids: subtitle probe must seek by ItemId, got: {plan:?}"
            );
            assert!(
                !plan.iter().any(|s| s.contains("TEMP B-TREE")),
                "{n} ids: subtitle probe must not sort for DISTINCT, got: {plan:?}"
            );
        }
    }

    /// Seeds one minimal `BaseItems` row through the neutral executor, so the
    /// same fixture stands on either backend.
    async fn seed_neutral(db: &Database, id: Uuid) {
        let mut sql = Sql::new(
            r#"INSERT INTO "BaseItems"
               ("Id", "Type", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie",
                "IsRepeat", "IsSeries", "IsVirtualItem")
               VALUES (?, 'Movie', 0, 0, 0, 0, 0, 0, 0)"#,
        );
        sql.bind(Value::Text(ferrofin_db::store::guid_to_db(id)));
        let mut connection = db.acquire_writer().await.expect("writer");
        connection.execute(&sql).await.expect("seed item");
    }

    /// Sets one item's `Data` blob through the neutral executor.
    async fn set_data(db: &Database, id: Uuid, data: Option<&str>) {
        let mut sql = Sql::new(r#"UPDATE "BaseItems" SET "Data" = ?2 WHERE "Id" = ?1"#);
        sql.bind(Value::Text(ferrofin_db::store::guid_to_db(id)));
        match data {
            Some(data) => sql.bind(Value::Text(data.to_owned())),
            None => sql.bind_typed(Value::Null, "text"),
        };
        let mut connection = db.acquire_writer().await.expect("writer");
        connection.execute(&sql).await.expect("set data");
    }

    /// One item's stored `Data` blob, `None` when the row or the blob is absent.
    async fn get_data(db: &Database, id: Uuid) -> Option<String> {
        let mut sql = Sql::new(r#"SELECT "Data" FROM "BaseItems" WHERE "Id" = ?1"#);
        sql.bind(Value::Text(ferrofin_db::store::guid_to_db(id)));
        let mut connection = db.acquire().await.expect("reader");
        let rows = connection.fetch_all(&sql).await.expect("read data");
        rows.first()
            .and_then(|row| row.text("Data").map(str::to_owned))
    }

    /// One labelled observation, so the two backends can be compared.
    fn note(out: &mut Vec<String>, label: &str, value: impl std::fmt::Debug) {
        out.push(format!("{label}: {value:?}"));
    }

    /// Runs every ported function against `db` and returns what each answered,
    /// one labelled line each, so the two backends can be compared.
    #[allow(clippy::too_many_lines)] // one linear scenario over the repository
    async fn exercise(db: &Database) -> Vec<String> {
        let repo = FerrofinMediaStreamRepository::new(db.clone());
        let mut out = Vec::new();
        let item1 = Uuid::from_u128(0xA001);
        let item2 = Uuid::from_u128(0xA002);
        seed_neutral(db, item1).await;
        seed_neutral(db, item2).await;

        let mut video = stream(0, 1, None);
        video.average_frame_rate = Some(24.5);
        video.bit_depth = Some(10);
        video.bl_present_flag = Some(true);
        video.height = Some(1080);
        video.is_default = true;
        video.level = Some(4.1);
        video.width = Some(1920);
        repo.save_media_streams(
            item1,
            &[video, stream(1, 0, Some("eng")), stream(2, 2, Some("eng"))],
        )
        .await
        .expect("save item1");
        let lyric_disc = crate::db_error::media_stream_type_disc(MediaStreamType::Lyric);
        repo.save_media_streams(
            item2,
            &[
                stream(0, 2, Some("fra")),
                stream(1, lyric_disc, Some("eng")),
            ],
        )
        .await
        .expect("save item2");

        let shape = |rows: Vec<MediaStreamInfoEntity>| {
            rows.iter()
                .map(|s| {
                    (
                        s.stream_index,
                        s.stream_type,
                        s.codec.clone(),
                        s.language.clone(),
                        s.average_frame_rate,
                        s.bit_depth,
                        s.bl_present_flag,
                        s.height,
                        s.is_default,
                        s.level,
                        s.width,
                    )
                })
                .collect::<Vec<_>>()
        };
        note(
            &mut out,
            "all",
            shape(
                repo.get_media_streams(&MediaStreamQuery {
                    item_id: item1,
                    stream_type: None,
                    index: None,
                })
                .await
                .expect("all"),
            ),
        );
        note(
            &mut out,
            "audio",
            shape(
                repo.get_media_streams(&MediaStreamQuery {
                    item_id: item1,
                    stream_type: Some(MediaStreamType::Audio),
                    index: None,
                })
                .await
                .expect("audio"),
            ),
        );
        note(
            &mut out,
            "by index",
            shape(
                repo.get_media_streams(&MediaStreamQuery {
                    item_id: item1,
                    stream_type: None,
                    index: Some(2),
                })
                .await
                .expect("by index"),
            ),
        );

        let batch = repo
            .get_media_streams_batch(&[item1, item2])
            .await
            .expect("batch");
        let mut batch_shape: Vec<(String, usize, Vec<i64>)> = batch
            .iter()
            .map(|(id, rows)| {
                (
                    id.to_string(),
                    rows.len(),
                    rows.iter().map(|s| s.stream_index).collect(),
                )
            })
            .collect();
        batch_shape.sort();
        note(&mut out, "batch", batch_shape);

        let mut subs = repo
            .get_item_ids_with_subtitles(&[item1, item2])
            .await
            .expect("subtitle probe");
        subs.sort();
        note(&mut out, "with subtitles", subs);
        let mut lyrics = repo
            .get_item_ids_with_lyrics(&[item1, item2])
            .await
            .expect("lyric probe");
        lyrics.sort();
        note(&mut out, "with lyrics", lyrics);

        let mut sub_langs = repo
            .get_media_stream_languages(MediaStreamType::Subtitle)
            .await
            .expect("subtitle languages");
        sub_langs.sort();
        note(&mut out, "subtitle languages", sub_langs);
        note(
            &mut out,
            "audio languages",
            repo.get_media_stream_languages(MediaStreamType::Audio)
                .await
                .expect("audio languages"),
        );

        // `sync_has_subtitles` over the stored-blob shapes the SQLite suite
        // pins: the answer is compared as parsed JSON, because PostgreSQL's
        // `jsonb` spelling differs from SQLite's `json_set` text.
        note(
            &mut out,
            "sync absent is ok",
            repo.sync_has_subtitles(Uuid::from_u128(0xFA17))
                .await
                .is_ok(),
        );
        let cases: [(Option<&str>, bool); 8] = [
            (None, true),
            (Some(""), false),
            (Some(r#"{"A":1}"#), false),
            (Some(r#"{"HasSubtitles":null}"#), true),
            (Some(r#"{"HasSubtitles":true,"A":1}"#), false),
            (Some(r#"{"HasSubtitles": true, "A" : 1}"#), true),
            (Some("not json"), true),
            (Some("[1]"), true),
        ];
        for (i, (data, subtitle)) in cases.iter().enumerate() {
            let item = Uuid::from_u128(0xB000 + u128::try_from(i).expect("case index"));
            seed_neutral(db, item).await;
            set_data(db, item, *data).await;
            let mut rows = vec![stream(0, 1, None)];
            if *subtitle {
                rows.push(stream(1, 2, Some("eng")));
            }
            repo.save_media_streams(item, &rows).await.expect("rows");
            repo.sync_has_subtitles(item).await.expect("sync");
            let stored = get_data(db, item).await;
            let canonical = stored.map(|raw| {
                serde_json::from_str::<serde_json::Value>(&raw)
                    .map_or_else(|_| raw.clone(), |value| value.to_string())
            });
            note(&mut out, &format!("sync case {i}"), canonical);
        }

        // A second save replaces the item's streams wholesale.
        repo.save_media_streams(item1, &[stream(0, 1, None)])
            .await
            .expect("replace");
        note(
            &mut out,
            "after replace",
            repo.get_media_streams(&MediaStreamQuery {
                item_id: item1,
                stream_type: None,
                index: None,
            })
            .await
            .expect("after replace")
            .len(),
        );
        out
    }

    /// The media-stream repository answers the same on both backends: a rich
    /// stream row round-trips (reals, optionals, flags), the filtered, batch,
    /// probe and language reads agree, a wholesale re-save replaces, and
    /// `sync_has_subtitles` stores the same flag from every blob shape —
    /// including leaving a non-JSON or non-object blob untouched.
    #[tokio::test]
    async fn media_streams_round_trip_on_both_backends() {
        let sqlite = test_db().await;
        let expected = exercise(&sqlite).await;
        assert!(
            expected
                .contains(&"with subtitles: [00000000-0000-0000-0000-00000000a001, 00000000-0000-0000-0000-00000000a002]".to_owned()),
            "both items carry subtitles: {expected:?}"
        );
        assert!(
            expected.contains(&"sync case 6: Some(\"not json\")".to_owned()),
            "an invalid blob is left alone: {expected:?}"
        );

        let Some(test) = PostgresTest::new().await else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
            return;
        };
        let actual = exercise(&test.db).await;
        test.cleanup().await;
        assert_eq!(expected, actual, "media streams answer the same on both");
    }
}
