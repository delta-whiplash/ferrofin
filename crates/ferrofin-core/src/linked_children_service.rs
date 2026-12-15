//! [`FerrofinLinkedChildrenService`] — the concrete [`LinkedChildrenService`] over
//! `ferrofin-db`.
//!
//! Port of `LinkedChildrenService`. Operates on the `LinkedChildren` table (a
//! directed `(ParentId, ChildId, ChildType)` edge, e.g. a playlist entry or an
//! alternate version). The C# service resolves `FindArtists` to deserialized
//! `MusicArtist` domain objects via `IItemQueryHelpers`; the trait here returns
//! the raw [`BaseItemEntity`] artist rows (deserialization is a DTO-layer
//! concern), so no query-helper sibling is needed.
//!
//! `ChildType` is the stored discriminant of `LinkedChildType` (`Manual = 0`,
//! `Shortcut = 1`). The manual-only operations (`get_manual_linked_parent_ids`,
//! `reroute_linked_children`) filter on `ChildType = 0`, matching C#'s
//! `DbLinkedChildType.Manual`.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use ferrofin_db::Database;
use ferrofin_db::dialect::Sql;
use ferrofin_db::entities::base_items::BaseItemEntity;
use ferrofin_db::store::guid_to_db;
use ferrofin_db::transfer::Value as DbValue;
use ferrofin_model::data::BaseItemKind;
use uuid::Uuid;

use ferrofin_traits::error::ServiceError;
use ferrofin_traits::persistence::LinkedChildrenService;

use crate::item_type_lookup::stored_type_name;

/// The stored `LinkedChildren.ChildType` discriminant for a manually linked
/// child (C# `LinkedChildType.Manual`).
const MANUAL_CHILD_TYPE: i32 = 0;

/// The concrete linked-children service.
#[derive(Clone)]
pub struct FerrofinLinkedChildrenService {
    db: Database,
    /// The playlist manager's entry-edit lock
    /// (`FerrofinItemPersistenceService::playlist_entry_edits`), taken
    /// before the writer by [`LinkedChildrenService::reroute_linked_children`]:
    /// a reroute landing between an edit's read and its rewrite would be
    /// undone by the rewrite.
    entry_edits: Arc<tokio::sync::Mutex<()>>,
}

impl std::fmt::Debug for FerrofinLinkedChildrenService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FerrofinLinkedChildrenService")
            .finish_non_exhaustive()
    }
}

impl FerrofinLinkedChildrenService {
    /// Creates a linked-children service over the given database.
    #[must_use]
    pub fn new(db: Database) -> Self {
        Self {
            db,
            entry_edits: Arc::default(),
        }
    }

    /// Shares the playlist manager's entry-edit lock
    /// (`FerrofinItemPersistenceService::playlist_entry_edits`), so a reroute
    /// never lands between an edit's read and its rewrite. Called once by the
    /// composition root.
    #[must_use]
    pub fn with_entry_edits(mut self, lock: Arc<tokio::sync::Mutex<()>>) -> Self {
        self.entry_edits = lock;
        self
    }
}

#[async_trait]
impl LinkedChildrenService for FerrofinLinkedChildrenService {
    async fn get_linked_children_ids(
        &self,
        parent_id: Uuid,
        child_type: Option<i32>,
    ) -> Result<Vec<Uuid>, ServiceError> {
        let mut sql = Sql::new(r#"SELECT "ChildId" FROM "LinkedChildren" WHERE "ParentId" = ?1"#);
        sql.bind(DbValue::Text(guid_to_db(parent_id)));
        if let Some(ct) = child_type {
            sql.push(r#" AND "ChildType" = ?2"#);
            sql.bind(DbValue::Integer(i64::from(ct)));
        }
        sql.push(r#" ORDER BY "SortOrder""#);
        let mut connection = self
            .db
            .acquire()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let rows = connection
            .fetch_all(&sql)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        Ok(rows
            .iter()
            .filter_map(|row| row.text("ChildId"))
            .filter_map(|s| Uuid::parse_str(s).ok())
            .collect())
    }

    /// `LinkedChildrenService.FindArtists` (v12.4 `:83-108`): the artist
    /// rows whose `CleanName` is each name's clean value, grouped back onto
    /// every requested name that matched one.
    async fn find_artists(
        &self,
        artist_names: &[String],
    ) -> Result<HashMap<String, Vec<BaseItemEntity>>, ServiceError> {
        let mut result: HashMap<String, Vec<BaseItemEntity>> = HashMap::new();
        if artist_names.is_empty() {
            return Ok(result);
        }
        let Some(artist_type) = stored_type_name(BaseItemKind::MusicArtist) else {
            return Ok(result);
        };
        let clean_names: Vec<String> = artist_names
            .iter()
            .map(|n| crate::text_util::get_clean_value(n))
            .collect();

        // All placeholders are anonymous `?`: SQLite forbids mixing numbered
        // (`?1`) and anonymous placeholders in one statement, and this query
        // builds a dynamic `IN (?, …)` list.
        let mut sql =
            Sql::new(r#"SELECT * FROM "BaseItems" WHERE "Type" = ? AND "CleanName" IN ("#);
        for i in 0..clean_names.len() {
            if i > 0 {
                sql.push(", ");
            }
            sql.push("?");
        }
        sql.push(")");
        sql.bind(DbValue::Text(artist_type.to_owned()));
        for name in &clean_names {
            sql.bind(DbValue::Text(name.clone()));
        }
        let mut connection = self
            .db
            .acquire()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let db_rows = connection
            .fetch_all(&sql)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let rows: Vec<BaseItemEntity> = db_rows.iter().map(BaseItemEntity::from_db_row).collect();

        let mut by_clean: HashMap<&str, Vec<BaseItemEntity>> = HashMap::new();
        for row in &rows {
            if let Some(clean) = row.clean_name.as_deref() {
                by_clean.entry(clean).or_default().push(row.clone());
            }
        }
        for (name, clean) in artist_names.iter().zip(&clean_names) {
            if let Some(matches) = by_clean.get(clean.as_str()) {
                result.insert(name.clone(), matches.clone());
            }
        }
        Ok(result)
    }

    async fn get_manual_linked_parent_ids(
        &self,
        child_id: Uuid,
        parent_type: Option<BaseItemKind>,
    ) -> Result<Vec<Uuid>, ServiceError> {
        let parent_type_name = match parent_type {
            Some(kind) => match stored_type_name(kind) {
                Some(name) => Some(name),
                // A kind with no stored type name can have no matching parents.
                None => return Ok(Vec::new()),
            },
            None => None,
        };

        let mut sql = if parent_type_name.is_some() {
            Sql::new(
                r#"SELECT DISTINCT lc."ParentId" FROM "LinkedChildren" lc
                   JOIN "BaseItems" bi ON bi."Id" = lc."ParentId"
                   WHERE lc."ChildId" = ?1 AND lc."ChildType" = ?2 AND bi."Type" = ?3"#,
            )
        } else {
            Sql::new(
                r#"SELECT DISTINCT "ParentId" FROM "LinkedChildren"
                   WHERE "ChildId" = ?1 AND "ChildType" = ?2"#,
            )
        };
        sql.bind(DbValue::Text(guid_to_db(child_id)));
        sql.bind(DbValue::Integer(i64::from(MANUAL_CHILD_TYPE)));
        if let Some(type_name) = parent_type_name {
            sql.bind(DbValue::Text(type_name.to_owned()));
        }
        let mut connection = self
            .db
            .acquire()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let rows = connection
            .fetch_all(&sql)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        Ok(rows
            .iter()
            .filter_map(|row| row.text("ParentId"))
            .filter_map(|s| Uuid::parse_str(s).ok())
            .collect())
    }

    async fn reroute_linked_children(
        &self,
        from_child_id: Uuid,
        to_child_id: Uuid,
    ) -> Result<Vec<Uuid>, ServiceError> {
        let _edits = self.entry_edits.lock().await;
        // Reads before it writes: lock first (see `Database::begin_write`).
        let mut tx = self
            .db
            .begin_write()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;

        let mut select = Sql::new(
            r#"SELECT DISTINCT "ParentId" FROM "LinkedChildren"
               WHERE "ChildId" = ?1 AND "ChildType" = ?2"#,
        );
        select.bind(DbValue::Text(guid_to_db(from_child_id)));
        select.bind(DbValue::Integer(i64::from(MANUAL_CHILD_TYPE)));
        let affected_rows = tx
            .fetch_all(&select)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let affected: Vec<String> = affected_rows
            .iter()
            .filter_map(|row| row.text("ParentId"))
            .map(str::to_owned)
            .collect();

        if affected.is_empty() {
            tx.commit()
                .await
                .map_err(|e| ServiceError::Backend(e.to_string()))?;
            return Ok(Vec::new());
        }

        // Delete edges whose parent already links the target (would collide on the
        // (ParentId, ChildId) primary key), then retarget the rest.
        let mut delete = Sql::new(
            r#"DELETE FROM "LinkedChildren"
               WHERE "ChildId" = ?1 AND "ChildType" = ?2
                 AND "ParentId" IN (SELECT "ParentId" FROM "LinkedChildren"
                     WHERE "ChildId" = ?3 AND "ChildType" = ?2)"#,
        );
        delete.bind(DbValue::Text(guid_to_db(from_child_id)));
        delete.bind(DbValue::Integer(i64::from(MANUAL_CHILD_TYPE)));
        delete.bind(DbValue::Text(guid_to_db(to_child_id)));
        tx.execute(&delete)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;

        let mut update = Sql::new(
            r#"UPDATE "LinkedChildren" SET "ChildId" = ?1
               WHERE "ChildId" = ?2 AND "ChildType" = ?3"#,
        );
        update.bind(DbValue::Text(guid_to_db(to_child_id)));
        update.bind(DbValue::Text(guid_to_db(from_child_id)));
        update.bind(DbValue::Integer(i64::from(MANUAL_CHILD_TYPE)));
        tx.execute(&update)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;

        tx.commit()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        // No `Data` sync: 12.0 keeps membership out of `Data` (`[JsonIgnore]`).
        Ok(affected
            .iter()
            .filter_map(|s| Uuid::parse_str(s).ok())
            .collect())
    }

    async fn upsert_linked_child(
        &self,
        parent_id: Uuid,
        child_id: Uuid,
        child_type: i32,
    ) -> Result<(), ServiceError> {
        // C# `LinkedChildrenService.UpsertLinkedChild` (12.0): find the
        // (parent, child) pair; present → only its ChildType is rewritten and
        // it keeps its position; absent → append at `MAX(SortOrder) + 1`. The
        // table's key is `(ParentId, SortOrder)`, so this is a lookup, not an
        // `ON CONFLICT` — playlists, which may hold the same item twice, never
        // go through here (see `CollectionManager::add_item_to_playlist`).
        let mut tx = self
            .db
            .begin()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let parent = guid_to_db(parent_id);
        let child = guid_to_db(child_id);
        let mut update = Sql::new(
            r#"UPDATE "LinkedChildren" SET "ChildType" = ?3
               WHERE "ParentId" = ?1 AND "ChildId" = ?2"#,
        );
        update.bind(DbValue::Text(parent.clone()));
        update.bind(DbValue::Text(child.clone()));
        update.bind(DbValue::Integer(i64::from(child_type)));
        let updated = tx
            .execute(&update)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        if updated == 0 {
            let mut insert = Sql::new(
                r#"INSERT INTO "LinkedChildren" ("ParentId", "SortOrder", "ChildId", "ChildType")
                   VALUES (?1,
                       (SELECT COALESCE(MAX("SortOrder"), -1) + 1
                        FROM "LinkedChildren" WHERE "ParentId" = ?1),
                       ?2, ?3)"#,
            );
            insert.bind(DbValue::Text(parent));
            insert.bind(DbValue::Text(child));
            insert.bind(DbValue::Integer(i64::from(child_type)));
            tx.execute(&insert)
                .await
                .map_err(|e| ServiceError::Backend(e.to_string()))?;
        }
        tx.commit()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::{FerrofinLinkedChildrenService, MANUAL_CHILD_TYPE};
    use crate::test_support::{seed_item, test_db};
    use ferrofin_model::data::BaseItemKind;
    use ferrofin_traits::persistence::LinkedChildrenService;
    use uuid::Uuid;

    #[tokio::test]
    async fn upsert_get_and_type_filter() {
        let db = test_db().await;
        let parent = Uuid::new_v4();
        let child_a = Uuid::new_v4();
        let child_b = Uuid::new_v4();
        for id in [parent, child_a, child_b] {
            seed_item(&db, id, BaseItemKind::Playlist).await;
        }
        let svc = FerrofinLinkedChildrenService::new(db);

        svc.upsert_linked_child(parent, child_a, MANUAL_CHILD_TYPE)
            .await
            .expect("insert a");
        svc.upsert_linked_child(parent, child_b, 1)
            .await
            .expect("insert b (shortcut)");

        let all = svc
            .get_linked_children_ids(parent, None)
            .await
            .expect("all");
        assert_eq!(all.len(), 2);

        let manual = svc
            .get_linked_children_ids(parent, Some(MANUAL_CHILD_TYPE))
            .await
            .expect("manual");
        assert_eq!(manual, vec![child_a]);

        // Upserting an existing pair updates its type rather than duplicating.
        svc.upsert_linked_child(parent, child_b, MANUAL_CHILD_TYPE)
            .await
            .expect("update b");
        let manual = svc
            .get_linked_children_ids(parent, Some(MANUAL_CHILD_TYPE))
            .await
            .expect("manual");
        assert_eq!(manual.len(), 2);
    }

    #[tokio::test]
    async fn manual_linked_parents_and_reroute() {
        let db = test_db().await;
        let parent1 = Uuid::new_v4();
        let parent2 = Uuid::new_v4();
        let from_child = Uuid::new_v4();
        let to_child = Uuid::new_v4();
        seed_item(&db, parent1, BaseItemKind::Playlist).await;
        seed_item(&db, parent2, BaseItemKind::BoxSet).await;
        seed_item(&db, from_child, BaseItemKind::Movie).await;
        seed_item(&db, to_child, BaseItemKind::Movie).await;
        let svc = FerrofinLinkedChildrenService::new(db);

        svc.upsert_linked_child(parent1, from_child, MANUAL_CHILD_TYPE)
            .await
            .expect("p1");
        svc.upsert_linked_child(parent2, from_child, MANUAL_CHILD_TYPE)
            .await
            .expect("p2");

        let all_parents = svc
            .get_manual_linked_parent_ids(from_child, None)
            .await
            .expect("parents");
        assert_eq!(all_parents.len(), 2);

        // Filter by parent kind (only the Playlist parent).
        let only_playlists = svc
            .get_manual_linked_parent_ids(from_child, Some(BaseItemKind::Playlist))
            .await
            .expect("playlist parents");
        assert_eq!(only_playlists, vec![parent1]);

        let affected = svc
            .reroute_linked_children(from_child, to_child)
            .await
            .expect("reroute");
        assert_eq!(affected.len(), 2);
        // The old child now has no manual parents; the new child has both.
        let manual_linked_parent_ids = svc
            .get_manual_linked_parent_ids(from_child, None)
            .await
            .expect("old");
        assert!(
            manual_linked_parent_ids.is_empty(),
            "{manual_linked_parent_ids:?}"
        );
        assert_eq!(
            svc.get_manual_linked_parent_ids(to_child, None)
                .await
                .expect("new")
                .len(),
            2
        );
    }

    /// A link upsert or reroute changes membership only, which 12.0 keeps out
    /// of `Data`, so it never writes a parent's `Data` and a `Data` write that
    /// would fail cannot fail the committed change.
    #[tokio::test]
    async fn membership_writes_never_write_data() {
        let db = test_db().await;
        let (playlist, from_child, to_child) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        seed_item(&db, playlist, BaseItemKind::Playlist).await;
        seed_item(&db, from_child, BaseItemKind::Movie).await;
        seed_item(&db, to_child, BaseItemKind::Movie).await;
        crate::item_data::fail_data_writes_of(&db, playlist).await;
        let svc = FerrofinLinkedChildrenService::new(db);

        svc.upsert_linked_child(playlist, from_child, MANUAL_CHILD_TYPE)
            .await
            .expect("upsert");
        assert_eq!(
            svc.reroute_linked_children(from_child, to_child)
                .await
                .expect("reroute"),
            vec![playlist]
        );
        assert_eq!(
            svc.get_manual_linked_parent_ids(to_child, None)
                .await
                .expect("parents"),
            vec![playlist]
        );
    }
}
