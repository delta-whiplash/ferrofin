//! [`FerrofinDisplayPreferencesManager`] — the concrete
//! [`DisplayPreferencesManager`] over `ferrofin-db`.
//!
//! Port of `Jellyfin.Server.Implementations.Users.DisplayPreferencesManager`.
//! The C# manager runs raw EF Core queries against four tables; those become
//! `sqlx` queries here over the matching `ferrofin-db` entities:
//! `DisplayPreferences`, `ItemDisplayPreferences`, `CustomItemDisplayPreferences`
//! (the `HomeSection` children of a display-preferences row are loaded by the
//! DTO layer, not here).
//!
//! Port departures:
//! - EF's `.Include(HomeSections)` eager-load has no `sqlx` equivalent, so the
//!   `HomeSection` children are loaded and rewritten through the explicit
//!   `list_home_sections`/`set_home_sections` seam methods, which delegate to
//!   `ferrofin-db` (`Database::home_sections` / `replace_home_sections`) — the
//!   raw SQL stays behind the persistence boundary. The flat
//!   [`DisplayPreferencesEntity`] row itself carries no children.
//! - The C# getters *create and persist* a default row when none exists
//!   (`Add` + `SaveChanges`). That is reproduced: a missing row is inserted with
//!   the Jellyfin default column values and re-read, so the returned entity
//!   always carries a real surrogate `Id`.
//! - `UpdateDisplayPreferences`/`UpdateItemDisplayPreferences` attach a modified
//!   entity in C#. Here they `UPDATE` the row the getter returned: by its
//!   unique `(UserId, ItemId, Client)` for display preferences, by `Id` for
//!   item display preferences, whose table has no unique index (an `upsert`
//!   is unnecessary — the getters guarantee the row exists before a client
//!   edits it).
//! - `Guid` identity arguments are [`Uuid`]; they are bound in the canonical
//!   storage form ([`guid_to_db`], uppercase hyphenated) to match the `TEXT`
//!   columns, consistent with the rest of the crate.

use std::collections::HashMap;

use async_trait::async_trait;
use ferrofin_db::Database;
use ferrofin_db::dialect::Sql;
use ferrofin_db::entities::display_preferences::{
    DisplayPreferencesEntity, HomeSectionEntity, ItemDisplayPreferencesEntity,
};
use ferrofin_db::store::guid_to_db;
use ferrofin_db::transfer::Value;
use ferrofin_traits::configuration::DisplayPreferencesManager;
use ferrofin_traits::error::ServiceError;
use uuid::Uuid;

/// The concrete display-preferences manager.
#[derive(Clone)]
pub struct FerrofinDisplayPreferencesManager {
    db: Database,
}

impl std::fmt::Debug for FerrofinDisplayPreferencesManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FerrofinDisplayPreferencesManager")
            .finish_non_exhaustive()
    }
}

impl FerrofinDisplayPreferencesManager {
    /// Creates a display-preferences manager over the given database.
    #[must_use]
    pub fn new(db: Database) -> Self {
        Self { db }
    }
}

#[async_trait]
impl DisplayPreferencesManager for FerrofinDisplayPreferencesManager {
    async fn get_display_preferences(
        &self,
        user_id: Uuid,
        item_id: Uuid,
        client: &str,
    ) -> Result<DisplayPreferencesEntity, ServiceError> {
        let select = || {
            let mut sql = Sql::new(
                r#"SELECT * FROM "DisplayPreferences"
                   WHERE "UserId" = ?1 AND "ItemId" = ?2 AND "Client" = ?3"#,
            );
            sql.bind(Value::Text(guid_to_db(user_id)));
            sql.bind(Value::Text(guid_to_db(item_id)));
            sql.bind(Value::Text(client.to_owned()));
            sql
        };
        let mut connection = self
            .db
            .acquire()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let existing = connection
            .fetch_all(&select())
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        if let Some(row) = existing.first() {
            return Ok(DisplayPreferencesEntity::from_db_row(row));
        }
        drop(connection);

        // No row: insert the Jellyfin defaults (mirrors the C#
        // `new DisplayPreferences(userId, itemId, client)` constructor defaults)
        // and re-read so the caller sees the assigned surrogate id.
        //
        // `DO NOTHING`, because this is a *read* that auto-vivifies: two
        // concurrent `GET /DisplayPreferences/{id}` for the same
        // (user, item, client) both find no row and both reach this insert, and
        // the loser used to fail `IX_DisplayPreferences_UserId_ItemId_Client`
        // and 500. Yielding to the winner's row is exactly what the loser would
        // have done had it read a moment later; the re-read below returns it.
        let mut connection = self
            .db
            .acquire_writer()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let mut insert = Sql::new(
            r#"INSERT INTO "DisplayPreferences"
               ("ChromecastVersion", "Client", "DashboardTheme",
                "EnableNextVideoInfoOverlay", "IndexBy", "ItemId",
                "ScrollDirection", "ShowBackdrop", "ShowSidebar",
                "SkipBackwardLength", "SkipForwardLength", "TvHome", "UserId")
               VALUES (?1, ?2, NULL, ?3, NULL, ?4, ?5, ?6, ?7, ?8, ?9, NULL, ?10)
               ON CONFLICT("UserId", "ItemId", "Client") DO NOTHING"#,
        );
        insert.bind(Value::Integer(i64::from(DEFAULT_CHROMECAST_VERSION)));
        insert.bind(Value::Text(client.to_owned()));
        insert.bind(Value::Integer(i64::from(
            DEFAULT_ENABLE_NEXT_VIDEO_INFO_OVERLAY,
        )));
        insert.bind(Value::Text(guid_to_db(item_id)));
        insert.bind(Value::Integer(i64::from(DEFAULT_SCROLL_DIRECTION)));
        insert.bind(Value::Integer(i64::from(DEFAULT_SHOW_BACKDROP)));
        insert.bind(Value::Integer(i64::from(DEFAULT_SHOW_SIDEBAR)));
        insert.bind(Value::Integer(i64::from(DEFAULT_SKIP_BACKWARD_LENGTH)));
        insert.bind(Value::Integer(i64::from(DEFAULT_SKIP_FORWARD_LENGTH)));
        insert.bind(Value::Text(guid_to_db(user_id)));
        connection
            .execute(&insert)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        drop(connection);

        let mut connection = self
            .db
            .acquire()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let rows = connection
            .fetch_all(&select())
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        rows.first()
            .map(DisplayPreferencesEntity::from_db_row)
            .ok_or_else(|| ServiceError::Backend("the inserted preferences are missing".to_owned()))
    }

    async fn get_item_display_preferences(
        &self,
        user_id: Uuid,
        item_id: Uuid,
        client: &str,
    ) -> Result<ItemDisplayPreferencesEntity, ServiceError> {
        // v12.2 looks the row up by the item and, on a miss, stores the
        // defaults under that item (`new ItemDisplayPreferences(userId,
        // itemId, client)`, jellyfin/jellyfin#18259). An empty-GUID row an
        // older build stored is left alone: no item reads it.
        let select = || {
            let mut sql = Sql::new(
                r#"SELECT * FROM "ItemDisplayPreferences"
                   WHERE "UserId" = ?1 AND "ItemId" = ?2 AND "Client" = ?3
                   ORDER BY "Id" LIMIT 1"#,
            );
            sql.bind(Value::Text(guid_to_db(user_id)));
            sql.bind(Value::Text(guid_to_db(item_id)));
            sql.bind(Value::Text(client.to_owned()));
            sql
        };
        let mut connection = self
            .db
            .acquire()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let existing = connection
            .fetch_all(&select())
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        if let Some(row) = existing.first() {
            return Ok(ItemDisplayPreferencesEntity::from_db_row(row));
        }
        drop(connection);

        // The table has no unique index to dedupe on (only
        // `IX_ItemDisplayPreferences_UserId`), so the insert checks for the
        // row itself: two concurrent first GETs for the same item, serialised
        // by the single writer, store one row, and both re-read it.
        let mut connection = self
            .db
            .acquire_writer()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let mut insert = Sql::new(
            r#"INSERT INTO "ItemDisplayPreferences"
               ("Client", "IndexBy", "ItemId", "RememberIndexing",
                "RememberSorting", "SortBy", "SortOrder", "UserId", "ViewType")
               SELECT ?1, NULL, ?2, ?3, ?4, ?5, ?6, ?7, ?8
               WHERE NOT EXISTS (SELECT 1 FROM "ItemDisplayPreferences"
                                 WHERE "UserId" = ?7 AND "ItemId" = ?2 AND "Client" = ?1)"#,
        );
        insert.bind(Value::Text(client.to_owned()));
        insert.bind(Value::Text(guid_to_db(item_id)));
        insert.bind(Value::Integer(i64::from(DEFAULT_REMEMBER_INDEXING)));
        insert.bind(Value::Integer(i64::from(DEFAULT_REMEMBER_SORTING)));
        insert.bind(Value::Text(DEFAULT_SORT_BY.to_owned()));
        insert.bind(Value::Integer(i64::from(DEFAULT_SORT_ORDER)));
        insert.bind(Value::Text(guid_to_db(user_id)));
        insert.bind(Value::Integer(i64::from(DEFAULT_VIEW_TYPE)));
        connection
            .execute(&insert)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        drop(connection);

        let mut connection = self
            .db
            .acquire()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let rows = connection
            .fetch_all(&select())
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        rows.first()
            .map(ItemDisplayPreferencesEntity::from_db_row)
            .ok_or_else(|| {
                ServiceError::Backend("the inserted item preferences are missing".to_owned())
            })
    }

    async fn list_custom_item_display_preferences(
        &self,
        user_id: Uuid,
        item_id: Uuid,
        client: &str,
    ) -> Result<HashMap<String, Option<String>>, ServiceError> {
        let mut connection = self
            .db
            .acquire()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let mut sql = Sql::new(
            r#"SELECT "Key", "Value" FROM "CustomItemDisplayPreferences"
               WHERE "UserId" = ?1 AND "ItemId" = ?2 AND "Client" = ?3"#,
        );
        sql.bind(Value::Text(guid_to_db(user_id)));
        sql.bind(Value::Text(guid_to_db(item_id)));
        sql.bind(Value::Text(client.to_owned()));
        let rows = connection
            .fetch_all(&sql)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;

        Ok(rows
            .iter()
            .map(|row| {
                (
                    row.text("Key").unwrap_or_default().to_owned(),
                    row.text("Value").map(str::to_owned),
                )
            })
            .collect())
    }

    async fn set_custom_item_display_preferences(
        &self,
        user_id: Uuid,
        item_id: Uuid,
        client: &str,
        custom_preferences: &HashMap<String, Option<String>>,
    ) -> Result<(), ServiceError> {
        // C#: delete-all-then-insert inside one SaveChanges. Reproduced in a
        // transaction so the replacement is atomic.
        let mut tx = self
            .db
            .begin()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let mut delete = Sql::new(
            r#"DELETE FROM "CustomItemDisplayPreferences"
               WHERE "UserId" = ?1 AND "ItemId" = ?2 AND "Client" = ?3"#,
        );
        delete.bind(Value::Text(guid_to_db(user_id)));
        delete.bind(Value::Text(guid_to_db(item_id)));
        delete.bind(Value::Text(client.to_owned()));
        tx.execute(&delete)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;

        for (key, value) in custom_preferences {
            let mut insert = Sql::new(
                r#"INSERT INTO "CustomItemDisplayPreferences"
                   ("Client", "ItemId", "Key", "UserId", "Value")
                   VALUES (?1, ?2, ?3, ?4, ?5)"#,
            );
            insert.bind(Value::Text(client.to_owned()));
            insert.bind(Value::Text(guid_to_db(item_id)));
            insert.bind(Value::Text(key.clone()));
            insert.bind(Value::Text(guid_to_db(user_id)));
            match value {
                Some(value) => insert.bind(Value::Text(value.clone())),
                None => insert.bind_typed(Value::Null, "text"),
            };
            tx.execute(&insert)
                .await
                .map_err(|e| ServiceError::Backend(e.to_string()))?;
        }
        tx.commit()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        Ok(())
    }

    async fn update_display_preferences(
        &self,
        display_preferences: &DisplayPreferencesEntity,
    ) -> Result<(), ServiceError> {
        let mut connection = self
            .db
            .acquire_writer()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let mut sql = Sql::new(
            r#"UPDATE "DisplayPreferences" SET
                 "ChromecastVersion" = ?1, "DashboardTheme" = ?2,
                 "EnableNextVideoInfoOverlay" = ?3, "IndexBy" = ?4,
                 "ScrollDirection" = ?5, "ShowBackdrop" = ?6, "ShowSidebar" = ?7,
                 "SkipBackwardLength" = ?8, "SkipForwardLength" = ?9, "TvHome" = ?10
               WHERE "UserId" = ?11 AND "ItemId" = ?12 AND "Client" = ?13"#,
        );
        sql.bind(Value::Integer(i64::from(
            display_preferences.chromecast_version,
        )));
        match &display_preferences.dashboard_theme {
            Some(theme) => sql.bind(Value::Text(theme.clone())),
            None => sql.bind_typed(Value::Null, "text"),
        };
        sql.bind(Value::Integer(i64::from(
            display_preferences.enable_next_video_info_overlay,
        )));
        match display_preferences.index_by {
            Some(index_by) => sql.bind(Value::Integer(i64::from(index_by))),
            None => sql.bind_typed(Value::Null, "bigint"),
        };
        sql.bind(Value::Integer(i64::from(
            display_preferences.scroll_direction,
        )));
        sql.bind(Value::Integer(i64::from(display_preferences.show_backdrop)));
        sql.bind(Value::Integer(i64::from(display_preferences.show_sidebar)));
        sql.bind(Value::Integer(i64::from(
            display_preferences.skip_backward_length,
        )));
        sql.bind(Value::Integer(i64::from(
            display_preferences.skip_forward_length,
        )));
        match &display_preferences.tv_home {
            Some(tv_home) => sql.bind(Value::Text(tv_home.clone())),
            None => sql.bind_typed(Value::Null, "text"),
        };
        sql.bind(Value::Text(display_preferences.user_id.clone()));
        sql.bind(Value::Text(display_preferences.item_id.clone()));
        sql.bind(Value::Text(display_preferences.client.clone()));
        connection
            .execute(&sql)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        Ok(())
    }

    async fn update_item_display_preferences(
        &self,
        item_display_preferences: &ItemDisplayPreferencesEntity,
    ) -> Result<(), ServiceError> {
        let mut connection = self
            .db
            .acquire_writer()
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        let mut sql = Sql::new(
            r#"UPDATE "ItemDisplayPreferences" SET
                 "IndexBy" = ?1, "RememberIndexing" = ?2, "RememberSorting" = ?3,
                 "SortBy" = ?4, "SortOrder" = ?5, "ViewType" = ?6
               WHERE "Id" = ?7"#,
        );
        match item_display_preferences.index_by {
            Some(index_by) => sql.bind(Value::Integer(i64::from(index_by))),
            None => sql.bind_typed(Value::Null, "bigint"),
        };
        sql.bind(Value::Integer(i64::from(
            item_display_preferences.remember_indexing,
        )));
        sql.bind(Value::Integer(i64::from(
            item_display_preferences.remember_sorting,
        )));
        sql.bind(Value::Text(item_display_preferences.sort_by.clone()));
        sql.bind(Value::Integer(i64::from(
            item_display_preferences.sort_order,
        )));
        sql.bind(Value::Integer(i64::from(
            item_display_preferences.view_type,
        )));
        sql.bind(Value::Integer(item_display_preferences.id));
        connection
            .execute(&sql)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        Ok(())
    }

    async fn list_home_sections(
        &self,
        display_preferences_id: i64,
    ) -> Result<Vec<HomeSectionEntity>, ServiceError> {
        self.db
            .home_sections(display_preferences_id)
            .await
            .map_err(ServiceError::from)
    }

    async fn set_home_sections(
        &self,
        display_preferences_id: i64,
        sections: &[(i32, i32)],
    ) -> Result<(), ServiceError> {
        self.db
            .replace_home_sections(display_preferences_id, sections)
            .await
            .map_err(ServiceError::from)
    }
}

// Default column values for a freshly created preferences row, matching the C#
// `DisplayPreferences`/`ItemDisplayPreferences` entity constructors.
// Jellyfin's `DisplayPreferences` ctor defaults ChromecastVersion to `Stable` (0);
// it serializes to "stable". (Was 1/"unstable" — a parity diff vs Jellyfin.)
const DEFAULT_CHROMECAST_VERSION: i32 = 0;
// The C# `DisplayPreferences` ctor
// (v10.11.8 `Entities/DisplayPreferences.cs:20-33`) assigns ShowSidebar,
// ShowBackdrop, SkipForwardLength, SkipBackwardLength, ScrollDirection and
// ChromecastVersion — and never EnableNextVideoInfoOverlay, so a freshly
// created row carries the CLR default `false`. Only a POST turns it on.
const DEFAULT_ENABLE_NEXT_VIDEO_INFO_OVERLAY: bool = false;
const DEFAULT_SCROLL_DIRECTION: i32 = 0;
const DEFAULT_SHOW_BACKDROP: bool = true;
const DEFAULT_SHOW_SIDEBAR: bool = false;
const DEFAULT_SKIP_BACKWARD_LENGTH: i32 = 10_000;
const DEFAULT_SKIP_FORWARD_LENGTH: i32 = 30_000;
const DEFAULT_REMEMBER_INDEXING: bool = false;
const DEFAULT_REMEMBER_SORTING: bool = false;
const DEFAULT_SORT_BY: &str = "SortName";
const DEFAULT_SORT_ORDER: i32 = 0;
const DEFAULT_VIEW_TYPE: i32 = 0;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{seed_user, test_db};

    /// `GET /DisplayPreferences/{id}` auto-vivifies the row, so a client that
    /// opens two views at once runs two of these against the same
    /// `(user, item, client)`. Read-then-insert let both see "absent" and both
    /// insert; the loser failed `IX_DisplayPreferences_UserId_ItemId_Client`
    /// and the page 500'd. Every racer must get the same persisted row, and
    /// the same item display preferences row (that table has no unique index
    /// to fail, so a lost race would store a second row).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_first_gets_do_not_collide() {
        let db = test_db().await;
        let user = Uuid::new_v4();
        seed_user(&db, user).await;
        let item = Uuid::new_v4();
        let mgr = std::sync::Arc::new(FerrofinDisplayPreferencesManager::new(db));

        let mut tasks = Vec::new();
        for _ in 0..8 {
            let mgr = std::sync::Arc::clone(&mgr);
            tasks.push(tokio::spawn(async move {
                let prefs = mgr.get_display_preferences(user, item, "web").await?;
                let item_prefs = mgr.get_item_display_preferences(user, item, "web").await?;
                Ok::<_, ServiceError>((prefs.id, item_prefs.id))
            }));
        }
        let mut ids = Vec::new();
        for task in tasks {
            ids.push(
                task.await
                    .expect("join")
                    .expect("a concurrent first get must not fail"),
            );
        }
        assert!(
            ids.windows(2).all(|w| w[0] == w[1]),
            "every racer sees the one auto-vivified row: {ids:?}"
        );
    }

    #[tokio::test]
    async fn get_creates_and_persists_default_row() {
        let db = test_db().await;
        let user = Uuid::new_v4();
        seed_user(&db, user).await;
        let item = Uuid::new_v4();
        let mgr = FerrofinDisplayPreferencesManager::new(db);

        let row = mgr
            .get_display_preferences(user, item, "web")
            .await
            .expect("get");
        assert!(row.id > 0, "surrogate id assigned");
        assert_eq!(row.chromecast_version, 0); // Jellyfin default: Stable
        // Never assigned by the C# ctor, so the CLR default `false` wins.
        assert!(!row.enable_next_video_info_overlay);
        assert_eq!(row.skip_forward_length, 30_000);

        // Second call returns the same persisted row, not a new one.
        let again = mgr
            .get_display_preferences(user, item, "web")
            .await
            .expect("get again");
        assert_eq!(row.id, again.id);
    }

    #[tokio::test]
    async fn update_display_preferences_round_trips() {
        let db = test_db().await;
        let user = Uuid::new_v4();
        seed_user(&db, user).await;
        let item = Uuid::new_v4();
        let mgr = FerrofinDisplayPreferencesManager::new(db);

        let mut row = mgr
            .get_display_preferences(user, item, "web")
            .await
            .expect("get");
        row.dashboard_theme = Some("dark".to_owned());
        row.show_sidebar = true;
        row.skip_forward_length = 15_000;
        mgr.update_display_preferences(&row).await.expect("update");

        let reread = mgr
            .get_display_preferences(user, item, "web")
            .await
            .expect("reread");
        assert_eq!(reread.dashboard_theme.as_deref(), Some("dark"));
        assert!(reread.show_sidebar);
        assert_eq!(reread.skip_forward_length, 15_000);
    }

    #[tokio::test]
    async fn item_prefs_are_created_under_the_item_and_read_back() {
        let db = test_db().await;
        let user = Uuid::new_v4();
        seed_user(&db, user).await;
        let mgr = FerrofinDisplayPreferencesManager::new(db);
        let item = Uuid::new_v4();

        let created = mgr
            .get_item_display_preferences(user, item, "web")
            .await
            .expect("get item prefs");
        assert_eq!(created.item_id, guid_to_db(item));

        let reread = mgr
            .get_item_display_preferences(user, item, "web")
            .await
            .expect("reread");
        assert_eq!(reread, created);
    }

    #[tokio::test]
    async fn custom_prefs_replace_atomically() {
        let db = test_db().await;
        let user = Uuid::new_v4();
        seed_user(&db, user).await;
        let item = Uuid::new_v4();
        let mgr = FerrofinDisplayPreferencesManager::new(db);

        let mut prefs = HashMap::new();
        prefs.insert("a".to_owned(), Some("1".to_owned()));
        prefs.insert("b".to_owned(), None);
        mgr.set_custom_item_display_preferences(user, item, "web", &prefs)
            .await
            .expect("set");

        let got = mgr
            .list_custom_item_display_preferences(user, item, "web")
            .await
            .expect("list");
        assert_eq!(got.get("a"), Some(&Some("1".to_owned())));
        assert_eq!(got.get("b"), Some(&None));

        // Replacing wipes the previous set.
        let mut next = HashMap::new();
        next.insert("c".to_owned(), Some("3".to_owned()));
        mgr.set_custom_item_display_preferences(user, item, "web", &next)
            .await
            .expect("replace");
        let got = mgr
            .list_custom_item_display_preferences(user, item, "web")
            .await
            .expect("list2");
        assert_eq!(got.len(), 1);
        assert_eq!(got.get("c"), Some(&Some("3".to_owned())));
    }

    /// What one backend observed, to compare SQLite against PostgreSQL.
    /// Surrogate ids are zeroed (identity relations are kept as id
    /// differences), so the observations do not depend on either backend's
    /// starting sequence value.
    #[derive(Debug, PartialEq, Eq)]
    struct DisplayObservations {
        web_default: DisplayPreferencesEntity,
        web_reread_id_diff: i64,
        web_updated: DisplayPreferencesEntity,
        web_nulled: DisplayPreferencesEntity,
        tv_default: DisplayPreferencesEntity,
        tv_id_diff: i64,
        other_user_default: DisplayPreferencesEntity,
        other_user_id_diff: i64,
        item_default: ItemDisplayPreferencesEntity,
        item_reread_id_diff: i64,
        item_updated: ItemDisplayPreferencesEntity,
        item_nulled: ItemDisplayPreferencesEntity,
        item_tv_default: ItemDisplayPreferencesEntity,
        item_tv_id_diff: i64,
        item_other_user_default: ItemDisplayPreferencesEntity,
        custom_missing: Vec<(String, Option<String>)>,
        custom_web_initial: Vec<(String, Option<String>)>,
        custom_tv: Vec<(String, Option<String>)>,
        custom_web_after_tv: Vec<(String, Option<String>)>,
        custom_web_final: Vec<(String, Option<String>)>,
        custom_tv_final: Vec<(String, Option<String>)>,
    }

    /// Inserts one `Users` row through the neutral executor (the
    /// `test_support::seed_user` fixture is SQLite-pool-only).
    async fn seed_user_neutral(db: &ferrofin_db::Database, id: Uuid, username: &str) {
        let mut connection = db.acquire().await.expect("acquire");
        let mut sql = Sql::new(
            r#"INSERT INTO "Users"
               ("Id", "AuthenticationProviderId", "DisplayCollectionsView",
                "DisplayMissingEpisodes", "EnableAutoLogin", "EnableLocalPassword",
                "EnableNextEpisodeAutoPlay", "EnableUserPreferenceAccess",
                "HidePlayedInLatest", "InternalId", "InvalidLoginAttemptCount",
                "MaxActiveSessions", "MustUpdatePassword",
                "PasswordResetProviderId", "PlayDefaultAudioTrack",
                "RememberAudioSelections", "RememberSubtitleSelections",
                "RowVersion", "SubtitleMode", "SyncPlayAccess", "Username", "NormalizedUsername")
               VALUES (?1, '', 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, '', 1, 1, 1, 0, 0, 0, ?2, ?3)"#,
        );
        sql.bind(Value::Text(guid_to_db(id)));
        sql.bind(Value::Text(username.to_owned()));
        sql.bind(Value::Text(
            ferrofin_util::string_extensions::upper_invariant(username),
        ));
        connection.execute(&sql).await.expect("insert user");
    }

    /// `DisplayPreferencesEntity` with its surrogate id zeroed, for
    /// cross-backend comparison.
    fn display_without_id(mut entity: DisplayPreferencesEntity) -> DisplayPreferencesEntity {
        entity.id = 0;
        entity
    }

    /// `ItemDisplayPreferencesEntity` with its surrogate id zeroed.
    fn item_without_id(mut entity: ItemDisplayPreferencesEntity) -> ItemDisplayPreferencesEntity {
        entity.id = 0;
        entity
    }

    /// One custom-preferences map as a sorted list (the read carries no
    /// `ORDER BY`).
    fn sorted_custom(map: &HashMap<String, Option<String>>) -> Vec<(String, Option<String>)> {
        let mut entries: Vec<(String, Option<String>)> = map
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        entries.sort();
        entries
    }

    /// Saves and reads display preferences through the manager, returning
    /// everything observed: the auto-vivified defaults on missing rows,
    /// updates (including back to `NULL`), client- and user-scoped rows,
    /// and the custom key/value replacement.
    #[allow(clippy::too_many_lines)] // one linear scenario over the manager
    async fn exercise_display_preferences(db: &ferrofin_db::Database) -> DisplayObservations {
        let user = Uuid::from_u128(0x11CE_3001);
        let other_user = Uuid::from_u128(0x11CE_3002);
        let item = Uuid::from_u128(0x11CE_3003);
        let other_item = Uuid::from_u128(0x11CE_3004);
        seed_user_neutral(db, user, "dispref").await;
        seed_user_neutral(db, other_user, "dispref-other").await;

        let mgr = FerrofinDisplayPreferencesManager::new(db.clone());

        // Missing rows auto-vivify with the Jellyfin defaults and persist:
        // the re-read returns the same row.
        let web_default = mgr
            .get_display_preferences(user, item, "web")
            .await
            .expect("get web defaults");
        let web_reread = mgr
            .get_display_preferences(user, item, "web")
            .await
            .expect("reread web defaults");
        let web_reread_id_diff = web_reread.id - web_default.id;

        // A full update round-trips…
        let mut updated = web_default.clone();
        updated.chromecast_version = 1;
        updated.dashboard_theme = Some("dark".to_owned());
        updated.enable_next_video_info_overlay = true;
        updated.index_by = Some(2);
        updated.scroll_direction = 1;
        updated.show_backdrop = false;
        updated.show_sidebar = true;
        updated.skip_backward_length = 11_000;
        updated.skip_forward_length = 22_000;
        updated.tv_home = Some("home".to_owned());
        mgr.update_display_preferences(&updated)
            .await
            .expect("update web");
        let web_updated = mgr
            .get_display_preferences(user, item, "web")
            .await
            .expect("reread updated web");

        // …and nullable fields can be written back to NULL.
        let mut nulled = web_updated.clone();
        nulled.dashboard_theme = None;
        nulled.index_by = None;
        nulled.tv_home = None;
        mgr.update_display_preferences(&nulled)
            .await
            .expect("null out web");
        let web_nulled = mgr
            .get_display_preferences(user, item, "web")
            .await
            .expect("reread nulled web");

        // Another client and another user each get their own default row,
        // leaving the web row untouched.
        let tv_default = mgr
            .get_display_preferences(user, item, "tv")
            .await
            .expect("get tv defaults");
        let tv_id_diff = tv_default.id - web_default.id;
        let other_user_default = mgr
            .get_display_preferences(other_user, item, "web")
            .await
            .expect("get other user defaults");
        let other_user_id_diff = other_user_default.id - web_default.id;

        // Item preferences follow the same shape: defaults on a missing
        // row, an update, then `index_by` back to NULL.
        let item_default = mgr
            .get_item_display_preferences(user, item, "web")
            .await
            .expect("get item defaults");
        let item_reread = mgr
            .get_item_display_preferences(user, item, "web")
            .await
            .expect("reread item defaults");
        let item_reread_id_diff = item_reread.id - item_default.id;

        let mut item_updated_row = item_default.clone();
        item_updated_row.index_by = Some(1);
        item_updated_row.remember_indexing = true;
        item_updated_row.remember_sorting = true;
        item_updated_row.sort_by = "DateAdded".to_owned();
        item_updated_row.sort_order = 1;
        item_updated_row.view_type = 2;
        mgr.update_item_display_preferences(&item_updated_row)
            .await
            .expect("update item prefs");
        let item_updated = mgr
            .get_item_display_preferences(user, item, "web")
            .await
            .expect("reread updated item prefs");

        let mut item_nulled_row = item_updated.clone();
        item_nulled_row.index_by = None;
        mgr.update_item_display_preferences(&item_nulled_row)
            .await
            .expect("null item index_by");
        let item_nulled = mgr
            .get_item_display_preferences(user, item, "web")
            .await
            .expect("reread nulled item prefs");

        // Client- and user-scoped item rows start from the defaults too.
        let item_tv_default = mgr
            .get_item_display_preferences(user, item, "tv")
            .await
            .expect("get tv item defaults");
        let item_tv_id_diff = item_tv_default.id - item_default.id;
        let item_other_user_default = mgr
            .get_item_display_preferences(other_user, item, "web")
            .await
            .expect("get other user item defaults");

        // Custom preferences: empty on a missing row, scoped by client,
        // and replaced wholesale.
        let custom_missing = sorted_custom(
            &mgr.list_custom_item_display_preferences(user, other_item, "web")
                .await
                .expect("list missing custom prefs"),
        );
        let mut custom = HashMap::new();
        custom.insert("a".to_owned(), Some("1".to_owned()));
        custom.insert("b".to_owned(), None);
        mgr.set_custom_item_display_preferences(user, item, "web", &custom)
            .await
            .expect("set web custom prefs");
        let custom_web_initial = sorted_custom(
            &mgr.list_custom_item_display_preferences(user, item, "web")
                .await
                .expect("list web custom prefs"),
        );

        let mut custom_tv = HashMap::new();
        custom_tv.insert("a".to_owned(), Some("tv".to_owned()));
        mgr.set_custom_item_display_preferences(user, item, "tv", &custom_tv)
            .await
            .expect("set tv custom prefs");
        let custom_tv = sorted_custom(
            &mgr.list_custom_item_display_preferences(user, item, "tv")
                .await
                .expect("list tv custom prefs"),
        );
        let custom_web_after_tv = sorted_custom(
            &mgr.list_custom_item_display_preferences(user, item, "web")
                .await
                .expect("list web custom prefs after tv"),
        );

        let mut custom_replacement = HashMap::new();
        custom_replacement.insert("c".to_owned(), Some("3".to_owned()));
        mgr.set_custom_item_display_preferences(user, item, "web", &custom_replacement)
            .await
            .expect("replace web custom prefs");
        let custom_web_final = sorted_custom(
            &mgr.list_custom_item_display_preferences(user, item, "web")
                .await
                .expect("list replaced web custom prefs"),
        );
        let custom_tv_final = sorted_custom(
            &mgr.list_custom_item_display_preferences(user, item, "tv")
                .await
                .expect("list tv custom prefs after replace"),
        );

        DisplayObservations {
            web_default: display_without_id(web_default.clone()),
            web_reread_id_diff,
            web_updated: display_without_id(web_updated),
            web_nulled: display_without_id(web_nulled),
            tv_default: display_without_id(tv_default),
            tv_id_diff,
            other_user_default: display_without_id(other_user_default),
            other_user_id_diff,
            item_default: item_without_id(item_default.clone()),
            item_reread_id_diff,
            item_updated: item_without_id(item_updated),
            item_nulled: item_without_id(item_nulled),
            item_tv_default: item_without_id(item_tv_default),
            item_tv_id_diff,
            item_other_user_default: item_without_id(item_other_user_default),
            custom_missing,
            custom_web_initial,
            custom_tv,
            custom_web_after_tv,
            custom_web_final,
            custom_tv_final,
        }
    }

    /// The display-preferences round trip runs identically on SQLite and
    /// PostgreSQL.
    #[allow(clippy::too_many_lines)] // one linear scenario over both backends
    #[tokio::test]
    async fn display_preferences_runs_on_both_backends() {
        use ferrofin_db::Database;
        use ferrofin_db::executor::DbExec as _;
        use sqlx::Connection as _;
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT_SCHEMA: AtomicU64 = AtomicU64::new(0);

        let sqlite = test_db().await;
        let expected = exercise_display_preferences(&sqlite).await;
        assert_eq!(expected.web_reread_id_diff, 0, "the default row persists");
        assert_eq!(expected.web_default.chromecast_version, 0);
        assert!(!expected.web_default.enable_next_video_info_overlay);
        assert_eq!(expected.web_default.dashboard_theme, None);
        assert_eq!(expected.web_default.index_by, None);
        assert_eq!(expected.web_default.tv_home, None);
        assert!(expected.web_default.show_backdrop);
        assert!(!expected.web_default.show_sidebar);
        assert_eq!(expected.web_default.skip_backward_length, 10_000);
        assert_eq!(expected.web_default.skip_forward_length, 30_000);
        assert_eq!(
            expected.web_updated.dashboard_theme.as_deref(),
            Some("dark")
        );
        assert_eq!(expected.web_updated.tv_home.as_deref(), Some("home"));
        assert_eq!(expected.web_updated.index_by, Some(2));
        assert!(expected.web_updated.show_sidebar);
        assert!(!expected.web_updated.show_backdrop);
        assert_eq!(expected.web_updated.skip_forward_length, 22_000);
        assert_eq!(expected.web_nulled.dashboard_theme, None);
        assert_eq!(expected.web_nulled.index_by, None);
        assert_eq!(expected.web_nulled.tv_home, None);
        assert_eq!(
            expected.web_nulled.skip_backward_length, 11_000,
            "nulling the nullable fields keeps the rest of the update"
        );
        assert_ne!(expected.tv_id_diff, 0, "each client has its own row");
        assert_ne!(expected.other_user_id_diff, 0, "each user has its own row");
        assert_eq!(expected.tv_default.dashboard_theme, None);
        assert_eq!(expected.other_user_default.dashboard_theme, None);
        assert_eq!(expected.item_reread_id_diff, 0);
        assert_eq!(expected.item_default.sort_by, "SortName");
        assert_eq!(expected.item_default.index_by, None);
        assert!(!expected.item_default.remember_indexing);
        assert!(!expected.item_default.remember_sorting);
        assert_eq!(expected.item_default.sort_order, 0);
        assert_eq!(expected.item_default.view_type, 0);
        assert_eq!(expected.item_updated.index_by, Some(1));
        assert!(expected.item_updated.remember_indexing);
        assert!(expected.item_updated.remember_sorting);
        assert_eq!(expected.item_updated.sort_by, "DateAdded");
        assert_eq!(expected.item_updated.sort_order, 1);
        assert_eq!(expected.item_updated.view_type, 2);
        assert_eq!(expected.item_nulled.index_by, None);
        assert_eq!(expected.item_nulled.sort_by, "DateAdded");
        assert_ne!(expected.item_tv_id_diff, 0);
        assert_eq!(expected.item_tv_default.sort_by, "SortName");
        assert_eq!(expected.item_other_user_default.sort_by, "SortName");
        assert!(
            expected.custom_missing.is_empty(),
            "a missing custom row reads as empty"
        );
        assert_eq!(
            expected.custom_web_initial,
            vec![
                ("a".to_owned(), Some("1".to_owned())),
                ("b".to_owned(), None)
            ]
        );
        assert_eq!(
            expected.custom_tv,
            vec![("a".to_owned(), Some("tv".to_owned()))],
            "custom prefs are scoped by client"
        );
        assert_eq!(
            expected.custom_web_after_tv, expected.custom_web_initial,
            "writing the tv client leaves the web prefs alone"
        );
        assert_eq!(
            expected.custom_web_final,
            vec![("c".to_owned(), Some("3".to_owned()))],
            "replacing wipes the previous set"
        );
        assert_eq!(expected.custom_tv_final, expected.custom_tv);

        let Ok(url) = std::env::var("FERROFIN_TEST_DATABASE_URL") else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
            return;
        };
        let schema = format!(
            "disppref_{}_{}",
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
            admin
                .execute(&Sql::new(statement))
                .await
                .expect("admin statement");
        }
        let pg_db = Database::connect_postgres_in_schema(&url, &schema)
            .await
            .expect("postgres database");
        let model_db = Database::connect_in_memory().await.expect("sqlite model");
        model_db.run_migrations().await.expect("migrate model");
        let model = ferrofin_db::pg_schema::read_sqlite(model_db.pool())
            .await
            .expect("read schema");
        {
            let mut connection = pg_db.acquire().await.expect("acquire");
            for statement in ferrofin_db::pg_schema::translate(&model) {
                connection
                    .execute(&Sql::new(statement))
                    .await
                    .expect("apply schema");
            }
        }
        let actual = exercise_display_preferences(&pg_db).await;
        drop(pg_db);
        admin
            .execute(&Sql::new(format!("DROP SCHEMA \"{schema}\" CASCADE")))
            .await
            .ok();
        assert_eq!(
            expected, actual,
            "the display-preferences round trip agrees"
        );
    }
}
