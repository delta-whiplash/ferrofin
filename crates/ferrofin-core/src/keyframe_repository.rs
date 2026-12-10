//! [`FerrofinKeyframeRepository`] — the concrete [`KeyframeRepository`] over
//! `ferrofin-db`.
//!
//! Port of `KeyframeRepository`. The `KeyframeData` table holds one row per item
//! (its primary key is `ItemId`). In C# `SaveKeyframeDataAsync` deletes then
//! re-inserts inside a transaction; that is preserved so a save fully replaces
//! the item's keyframe row. The C# `Map` between the entity and the
//! `MediaEncoding.Keyframes.KeyframeData` DTO is a DTO-layer concern; the trait
//! works directly on [`KeyframeDataEntity`] rows, so no mapping is done here (the
//! `KeyframeTicks` JSON stays as its raw string).
//!
//! A deletion (a changed file's prune) drops the result of an extraction that
//! began before it ([`KeyframeRepository::save_extracted_keyframe_data`]), which
//! upstream's `CacheDecorator` saves whatever happened meanwhile.

use std::sync::Arc;

use async_trait::async_trait;
use ferrofin_db::Database;
use ferrofin_db::dialect::Sql;
use ferrofin_db::entities::base_items::KeyframeDataEntity;
use ferrofin_db::executor::DbRow;
use ferrofin_db::store::guid_to_db;
use ferrofin_db::transfer::Value;
use ferrofin_util::change_watch::{ChangeWatch, Watch};
use uuid::Uuid;

use ferrofin_traits::error::ServiceError;
use ferrofin_traits::persistence::KeyframeRepository;

use crate::db_error::db_err;

/// The concrete keyframe repository.
#[derive(Clone)]
pub struct FerrofinKeyframeRepository {
    db: Database,
    /// The items an extraction is running for, shared by the clones.
    extractions: Arc<ChangeWatch<Uuid>>,
}

impl std::fmt::Debug for FerrofinKeyframeRepository {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FerrofinKeyframeRepository")
            .finish_non_exhaustive()
    }
}

impl FerrofinKeyframeRepository {
    /// Creates a keyframe repository over the given database.
    #[must_use]
    pub fn new(db: Database) -> Self {
        Self {
            db,
            extractions: Arc::default(),
        }
    }
}

/// One `KeyframeData` row from a neutral row.
fn keyframe_row(row: &DbRow) -> Result<KeyframeDataEntity, ServiceError> {
    let missing = || ServiceError::Backend("a KeyframeData row lost a column".to_owned());
    Ok(KeyframeDataEntity {
        item_id: row.text("ItemId").ok_or_else(missing)?.to_owned(),
        keyframe_ticks: row.text("KeyframeTicks").map(str::to_owned),
        total_duration: row.integer("TotalDuration").ok_or_else(missing)?,
    })
}

#[async_trait]
impl KeyframeRepository for FerrofinKeyframeRepository {
    async fn get_keyframe_data(
        &self,
        item_id: Uuid,
    ) -> Result<Vec<KeyframeDataEntity>, ServiceError> {
        let mut connection = self
            .db
            .acquire()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let mut sql = Sql::new(r#"SELECT * FROM "KeyframeData" WHERE "ItemId" = ?1"#);
        sql.bind(Value::Text(guid_to_db(item_id)));
        let rows = connection
            .fetch_all(&sql)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        rows.iter().map(keyframe_row).collect()
    }

    async fn save_keyframe_data(
        &self,
        item_id: Uuid,
        data: &KeyframeDataEntity,
    ) -> Result<(), ServiceError> {
        let mut tx = self
            .db
            .begin()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let mut delete = Sql::new(r#"DELETE FROM "KeyframeData" WHERE "ItemId" = ?1"#);
        delete.bind(Value::Text(guid_to_db(item_id)));
        tx.execute(&delete)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let mut insert = Sql::new(
            r#"INSERT INTO "KeyframeData" ("ItemId", "KeyframeTicks", "TotalDuration")
               VALUES (?1, ?2, ?3)"#,
        );
        insert.bind(Value::Text(guid_to_db(item_id)));
        match &data.keyframe_ticks {
            Some(ticks) => insert.bind(Value::Text(ticks.clone())),
            None => insert.bind_typed(Value::Null, "text"),
        };
        insert.bind(Value::Integer(data.total_duration));
        tx.execute(&insert)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        tx.commit()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        Ok(())
    }

    async fn delete_keyframe_data(&self, item_id: Uuid) -> Result<(), ServiceError> {
        let mut connection = self
            .db
            .acquire_writer()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let mut sql = Sql::new(r#"DELETE FROM "KeyframeData" WHERE "ItemId" = ?1"#);
        sql.bind(Value::Text(guid_to_db(item_id)));
        let delete = connection.execute(&sql);
        self.extractions
            .change(&item_id, delete)
            .await
            .map_err(|e| db_err(e.into()))?;
        Ok(())
    }

    async fn watch_keyframe_data(&self, item_id: Uuid) -> Watch<Uuid> {
        self.extractions.watch(item_id).await
    }

    async fn save_extracted_keyframe_data(
        &self,
        watch: Watch<Uuid>,
        data: &KeyframeDataEntity,
    ) -> Result<bool, ServiceError> {
        let item_id = *watch.key();
        match self
            .extractions
            .commit(watch, self.save_keyframe_data(item_id, data))
            .await
        {
            Some(saved) => saved.map(|()| true),
            None => Ok(false),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::FerrofinKeyframeRepository;
    use crate::test_support::{seed_item, test_db};
    use ferrofin_db::entities::base_items::KeyframeDataEntity;
    use ferrofin_model::data::BaseItemKind;
    use ferrofin_traits::persistence::KeyframeRepository;
    use uuid::Uuid;

    #[tokio::test]
    async fn save_get_and_delete_keyframes() {
        let db = test_db().await;
        let item = Uuid::new_v4();
        seed_item(&db, item, BaseItemKind::Movie).await;
        let repo = FerrofinKeyframeRepository::new(db);

        let data = KeyframeDataEntity {
            item_id: item.to_string(),
            keyframe_ticks: Some("[0,100,200]".to_owned()),
            total_duration: 300,
        };
        repo.save_keyframe_data(item, &data).await.expect("save");

        let got = repo.get_keyframe_data(item).await.expect("get");
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].total_duration, 300);
        assert_eq!(got[0].keyframe_ticks.as_deref(), Some("[0,100,200]"));

        // A second save replaces the single row rather than duplicating it.
        let data2 = KeyframeDataEntity {
            total_duration: 500,
            ..data
        };
        repo.save_keyframe_data(item, &data2).await.expect("resave");
        let got = repo.get_keyframe_data(item).await.expect("get");
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].total_duration, 500);

        repo.delete_keyframe_data(item).await.expect("delete");
        let keyframe_data = repo.get_keyframe_data(item).await.expect("get");
        assert!(keyframe_data.is_empty(), "{keyframe_data:?}");
    }
}
