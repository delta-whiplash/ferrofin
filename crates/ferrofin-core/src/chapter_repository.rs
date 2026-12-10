//! [`FerrofinChapterRepository`] — the concrete [`ChapterRepository`] over
//! `ferrofin-db`.
//!
//! Port of `ChapterRepository`. Reads and writes the `Chapters` table. In C# the
//! repository maps between the persisted `Chapter` entity and the domain
//! `ChapterInfo` (computing an image cache tag via `IImageProcessor`); the trait
//! here works directly on [`ChapterEntity`] rows (per the persistence-trait port
//! rules), so the `IImageProcessor` dependency — a pure DTO-layer concern — is
//! not needed and the save/get are plain row operations.
//!
//! `SaveChapters` in C# deletes then re-inserts inside a transaction; that is
//! preserved here so a save fully replaces the item's chapter set. The
//! zero-based [`ChapterEntity::chapter_index`] is taken from the caller-supplied
//! slice position, matching the C# `for (var i = 0; …)` indexing.

use async_trait::async_trait;
use ferrofin_db::Database;
use ferrofin_db::dialect::Sql;
use ferrofin_db::entities::base_items::ChapterEntity;
use ferrofin_db::executor::DbRow;
use ferrofin_db::store::{guid_to_db, opt_datetime_from_db, opt_datetime_to_db};
use ferrofin_db::transfer::Value;
use uuid::Uuid;

use ferrofin_traits::error::ServiceError;
use ferrofin_traits::persistence::ChapterRepository;

/// The columns a `Chapters` insert writes, in bind order.
const CHAPTER_COLUMNS: &str =
    r#""ItemId", "ChapterIndex", "ImageDateModified", "ImagePath", "Name", "StartPositionTicks""#;

/// The concrete chapter repository.
#[derive(Clone)]
pub struct FerrofinChapterRepository {
    db: Database,
}

impl std::fmt::Debug for FerrofinChapterRepository {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FerrofinChapterRepository")
            .finish_non_exhaustive()
    }
}

impl FerrofinChapterRepository {
    /// Creates a chapter repository over the given database.
    #[must_use]
    pub fn new(db: Database) -> Self {
        Self { db }
    }
}

/// One `Chapters` row from a neutral row.
fn chapter_row(row: &DbRow) -> Result<ChapterEntity, ServiceError> {
    let missing = || ServiceError::Backend("a Chapters row lost a column".to_owned());
    Ok(ChapterEntity {
        item_id: row.text("ItemId").ok_or_else(missing)?.to_owned(),
        chapter_index: row.integer("ChapterIndex").ok_or_else(missing)?,
        image_date_modified: opt_datetime_from_db(row.text("ImageDateModified")),
        image_path: row.text("ImagePath").map(str::to_owned),
        name: row.text("Name").map(str::to_owned),
        start_position_ticks: row.integer("StartPositionTicks").ok_or_else(missing)?,
    })
}

#[async_trait]
impl ChapterRepository for FerrofinChapterRepository {
    async fn delete_chapters(&self, item_id: Uuid) -> Result<(), ServiceError> {
        let mut connection = self
            .db
            .acquire_writer()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let mut sql = Sql::new(r#"DELETE FROM "Chapters" WHERE "ItemId" = ?1"#);
        sql.bind(Value::Text(guid_to_db(item_id)));
        connection
            .execute(&sql)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        Ok(())
    }

    async fn save_chapters(
        &self,
        item_id: Uuid,
        chapters: &[ChapterEntity],
    ) -> Result<(), ServiceError> {
        let mut tx = self
            .db
            .begin()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let mut delete = Sql::new(r#"DELETE FROM "Chapters" WHERE "ItemId" = ?1"#);
        delete.bind(Value::Text(guid_to_db(item_id)));
        tx.execute(&delete)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        // Many rows per statement (gl-1181): a scan saves every item's
        // chapters, one awaited statement per chapter otherwise.
        let item_id = guid_to_db(item_id);
        let columns = CHAPTER_COLUMNS.split(',').count();
        let mut index = 0_i64;
        for chunk in
            ferrofin_db::power_of_two_chunks(chapters, ferrofin_db::BATCH_BIND_CHUNK / columns)
        {
            let sql = format!(
                r#"INSERT INTO "Chapters" ({CHAPTER_COLUMNS}) VALUES {}"#,
                ferrofin_db::values_rows(chunk.len(), columns)
            );
            let mut statement = Sql::new(sql);
            for chapter in chunk {
                statement.bind(Value::Text(item_id.clone()));
                statement.bind(Value::Integer(index));
                match opt_datetime_to_db(chapter.image_date_modified) {
                    Some(date) => statement.bind(Value::Text(date)),
                    None => statement.bind_typed(Value::Null, "text"),
                };
                match &chapter.image_path {
                    Some(path) => statement.bind(Value::Text(path.clone())),
                    None => statement.bind_typed(Value::Null, "text"),
                };
                match &chapter.name {
                    Some(name) => statement.bind(Value::Text(name.clone())),
                    None => statement.bind_typed(Value::Null, "text"),
                };
                statement.bind(Value::Integer(chapter.start_position_ticks));
                index += 1;
            }
            tx.execute(&statement)
                .await
                .map_err(|e| ServiceError::Backend(e.to_string()))?;
        }
        tx.commit()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        Ok(())
    }

    async fn get_chapters(&self, item_id: Uuid) -> Result<Vec<ChapterEntity>, ServiceError> {
        let mut connection = self
            .db
            .acquire()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let mut sql = Sql::new(
            r#"SELECT * FROM "Chapters" WHERE "ItemId" = ?1 ORDER BY "StartPositionTicks""#,
        );
        sql.bind(Value::Text(guid_to_db(item_id)));
        connection
            .fetch_all(&sql)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?
            .iter()
            .map(chapter_row)
            .collect()
    }

    async fn get_chapters_batch(
        &self,
        item_ids: &[Uuid],
    ) -> Result<std::collections::HashMap<Uuid, Vec<ChapterEntity>>, ServiceError> {
        let mut map: std::collections::HashMap<Uuid, Vec<ChapterEntity>> =
            std::collections::HashMap::with_capacity(item_ids.len());
        if item_ids.is_empty() {
            return Ok(map);
        }
        for chunk in ferrofin_db::padded_in_chunks(item_ids) {
            let ph = ferrofin_db::numbered_placeholders(1..=chunk.len());
            let sql = format!(
                r#"SELECT * FROM "Chapters" WHERE "ItemId" IN ({ph})
                   ORDER BY "ItemId", "StartPositionTicks""#,
            );
            let mut statement = Sql::new(sql);
            for id in chunk {
                statement.bind(Value::Text(guid_to_db(*id)));
            }
            for chapter in self
                .db
                .acquire()
                .await
                .map_err(|e| ServiceError::Backend(e.to_string()))?
                .fetch_all(&statement)
                .await
                .map_err(|e| ServiceError::Backend(e.to_string()))?
                .iter()
                .map(chapter_row)
                .collect::<Result<Vec<_>, _>>()?
            {
                if let Ok(id) = Uuid::parse_str(&chapter.item_id) {
                    map.entry(id).or_default().push(chapter);
                }
            }
        }
        Ok(map)
    }

    async fn get_chapter(
        &self,
        item_id: Uuid,
        index: i32,
    ) -> Result<Option<ChapterEntity>, ServiceError> {
        let mut connection = self
            .db
            .acquire()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let mut sql =
            Sql::new(r#"SELECT * FROM "Chapters" WHERE "ItemId" = ?1 AND "ChapterIndex" = ?2"#);
        sql.bind(Value::Text(guid_to_db(item_id)));
        sql.bind(Value::Integer(i64::from(index)));
        connection
            .fetch_all(&sql)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?
            .first()
            .map(chapter_row)
            .transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::FerrofinChapterRepository;
    use crate::test_support::{seed_item, test_db};
    use ferrofin_db::entities::base_items::ChapterEntity;
    use ferrofin_model::data::BaseItemKind;
    use ferrofin_traits::persistence::ChapterRepository;
    use uuid::Uuid;

    fn chapter(name: &str, ticks: i64) -> ChapterEntity {
        ChapterEntity {
            item_id: String::new(),
            chapter_index: 0,
            image_date_modified: None,
            image_path: None,
            name: Some(name.to_owned()),
            start_position_ticks: ticks,
        }
    }

    #[tokio::test]
    async fn save_replaces_and_indexes_in_order() {
        let db = test_db().await;
        let item = Uuid::new_v4();
        seed_item(&db, item, BaseItemKind::Movie).await;
        let repo = FerrofinChapterRepository::new(db);

        repo.save_chapters(item, &[chapter("Intro", 0), chapter("Outro", 100)])
            .await
            .expect("save");

        let got = repo.get_chapters(item).await.expect("get");
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].chapter_index, 0);
        assert_eq!(got[1].chapter_index, 1);
        assert_eq!(got[0].name.as_deref(), Some("Intro"));

        // Re-saving fully replaces the previous set.
        repo.save_chapters(item, &[chapter("Only", 0)])
            .await
            .expect("resave");
        let got = repo.get_chapters(item).await.expect("get");
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].name.as_deref(), Some("Only"));
    }

    #[tokio::test]
    async fn get_single_and_delete() {
        let db = test_db().await;
        let item = Uuid::new_v4();
        seed_item(&db, item, BaseItemKind::Movie).await;
        let repo = FerrofinChapterRepository::new(db);
        repo.save_chapters(item, &[chapter("Intro", 0), chapter("Mid", 50)])
            .await
            .expect("save");

        let one = repo.get_chapter(item, 1).await.expect("get_chapter");
        assert_eq!(one.expect("present").name.as_deref(), Some("Mid"));
        assert!(repo.get_chapter(item, 9).await.expect("miss").is_none());

        repo.delete_chapters(item).await.expect("delete");
        let chapters = repo.get_chapters(item).await.expect("get");
        assert!(chapters.is_empty(), "{chapters:?}");
    }

    /// More chapters than one statement's rows are saved whole, each at its
    /// position (gl-1181).
    #[tokio::test]
    async fn a_long_chapter_list_is_saved_whole_and_in_order() {
        let db = test_db().await;
        let item = Uuid::new_v4();
        seed_item(&db, item, BaseItemKind::Movie).await;
        let repo = FerrofinChapterRepository::new(db);
        let chapters: Vec<ChapterEntity> = (0..200)
            .map(|i| chapter(&format!("Chapter {i}"), i * 10))
            .collect();
        repo.save_chapters(item, &chapters).await.expect("save");
        let got = repo.get_chapters(item).await.expect("get");
        let got: Vec<(i64, Option<String>)> =
            got.into_iter().map(|c| (c.chapter_index, c.name)).collect();
        let expected: Vec<(i64, Option<String>)> = (0..200)
            .map(|i| (i, Some(format!("Chapter {i}"))))
            .collect();
        assert_eq!(got, expected);
    }
}
