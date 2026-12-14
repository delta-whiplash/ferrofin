//! Preserve media written by the old collection-folder-parented scanner.
//!
//! D1 scans store media under physical location folders. A library may be removed
//! before its first D1 scan, so convert its existing hierarchy transactionally
//! before deleting the collection folder. Only hierarchy columns change: metadata,
//! media ids, owned extras and user data survive without a provider refresh.

use std::path::Path;

use chrono::{DateTime, Utc};
use ferrofin_db::{
    Database,
    backend::DbDialect,
    dialect::{Sql, insert_or_ignore},
    executor::{DbExec, DbRow},
    store::{datetime_to_db, guid_to_db},
    transfer::Value,
};
use ferrofin_model::data::BaseItemKind;
use ferrofin_traits::error::ServiceError;
use uuid::Uuid;

use crate::{
    db_error::db_err,
    item_type_lookup::{IdDerivation, derive_item_id_with, stored_type_name},
};

struct Child {
    id: String,
    path: Option<String>,
}

/// Hydrates one [`Child`] from a neutral row.
fn child_from_row(row: &DbRow) -> Child {
    Child {
        id: row.text("Id").unwrap_or_default().to_owned(),
        path: row.text("Path").map(str::to_owned),
    }
}

/// Convert only trees still directly parented by this collection folder.
/// A missing/malformed location description stops the removal instead of
/// cascading through media whose physical parent cannot be established.
#[allow(clippy::too_many_lines)] // one transaction: every child re-parented together
pub(crate) async fn preserve_children(
    db: &Database,
    collection: Uuid,
    aggregate: Uuid,
    mode: &IdDerivation,
    virtual_paths: &crate::virtual_paths::VirtualPathExpander,
) -> Result<(), ServiceError> {
    let cf = guid_to_db(collection);
    // Reads before it writes: lock first, as `BEGIN IMMEDIATE` did.
    let mut tx = db
        .begin_write()
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    let mut read = Sql::new(r#"SELECT "Id", "Path" FROM "BaseItems" WHERE "ParentId" = ?"#);
    read.bind(Value::Text(cf.clone()));
    let children: Vec<Child> = tx
        .fetch_all(&read)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?
        .iter()
        .map(child_from_row)
        .collect();
    if children.is_empty() {
        return Ok(());
    }
    let mut read = Sql::new(r#"SELECT "Path", "Data" FROM "BaseItems" WHERE "Id" = ?"#);
    read.bind(Value::Text(cf.clone()));
    let rows = tx
        .fetch_all(&read)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    let collection_row = rows
        .first()
        .ok_or_else(|| db_err(sqlx::Error::RowNotFound))?;
    let (path, data) = (
        collection_row.text("Path").map(str::to_owned),
        collection_row.text("Data").map(str::to_owned),
    );
    let data: serde_json::Value = data
        .as_deref()
        .and_then(|v| serde_json::from_str(v).ok())
        .unwrap_or_default();
    let locations: Vec<&str> = data["PhysicalLocationsList"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_str)
        .filter(|p| !p.is_empty() && Some(*p) != path.as_deref())
        .collect();
    let aggregate = guid_to_db(aggregate);
    for child in children {
        // A pathless virtual folder belongs to the same physical location as
        // its descendants. UNION also terminates on a corrupt parent cycle.
        let mut read = Sql::new(
            r#"WITH RECURSIVE tree(id) AS (
                SELECT "Id" FROM "BaseItems" WHERE "Id" = ?
                UNION SELECT b."Id" FROM "BaseItems" b JOIN tree t ON b."ParentId" = t.id
            ) SELECT b."Id", b."Path" FROM "BaseItems" b JOIN tree t ON b."Id" = t.id"#,
        );
        read.bind(Value::Text(child.id.clone()));
        let descendants: Vec<Child> = tx
            .fetch_all(&read)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?
            .iter()
            .map(child_from_row)
            .collect();
        // stored tokenised under the data directory (gl-1581); the locations
        // are the resolved directories
        let physical_path = child
            .path
            .as_deref()
            .or_else(|| descendants.iter().find_map(|row| row.path.as_deref()))
            .map(|path| virtual_paths.expand(path));
        let location = physical_path
            .as_deref()
            .and_then(|path| {
                locations
                    .iter()
                    .copied()
                    .filter(|location| Path::new(path).starts_with(location))
                    .max_by_key(|location| location.len())
            })
            .ok_or_else(|| {
                ServiceError::backend(format!(
                    "cannot preserve library item {}: no matching physical location",
                    child.id
                ))
            })?;
        let location = if location == "/" {
            location
        } else {
            location.trim_end_matches('/')
        };
        let id = derive_item_id_with(mode, BaseItemKind::Folder, location)
            .ok_or_else(|| ServiceError::backend("cannot derive the library location id"))?;
        let folder = guid_to_db(id);
        let now = Utc::now();
        let stored = virtual_paths.reverse(location);
        ensure_location(&mut tx, id, Some(&aggregate), &stored, (now, now)).await?;
        let mut update = Sql::new(r#"UPDATE "BaseItems" SET "ParentId" = ? WHERE "Id" = ?"#);
        update.bind(Value::Text(if child.id == folder {
            aggregate.clone()
        } else {
            folder.clone()
        }));
        update.bind(Value::Text(child.id.clone()));
        tx.execute(&update)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
        for row in descendants {
            let mut update = Sql::new(
                r#"UPDATE "BaseItems" SET "TopParentId" = ? WHERE "Id" = ? AND "TopParentId" = ?"#,
            );
            update.bind(Value::Text(folder.clone()));
            update.bind(Value::Text(row.id.clone()));
            update.bind(Value::Text(cf.clone()));
            tx.execute(&update)
                .await
                .map_err(|e| ServiceError::Backend(e.to_string()))?;
            if row.id == folder {
                continue;
            }
            let mut insert = Sql::new(insert_or_ignore(
                r#"INTO "AncestorIds" ("ItemId", "ParentItemId") VALUES (?, ?), (?, ?)"#,
                tx.dialect(),
            ));
            insert.bind(Value::Text(row.id.clone()));
            insert.bind(Value::Text(folder.clone()));
            insert.bind(Value::Text(row.id.clone()));
            insert.bind(Value::Text(aggregate.clone()));
            tx.execute(&insert)
                .await
                .map_err(|e| ServiceError::Backend(e.to_string()))?;
        }
    }
    tx.commit()
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))
}

/// Provision the physical parent inside the same transaction as its children:
/// the row `plan_location_folder` keeps for a library location, its own top
/// parent, with no parent when the aggregate root is not there yet. An existing
/// row stays as it is. `dates` are its `DateCreated` and `DateModified`.
async fn ensure_location(
    connection: &mut dyn DbExec,
    id: Uuid,
    aggregate: Option<&str>,
    location: &str,
    dates: (DateTime<Utc>, DateTime<Utc>),
) -> Result<(), ServiceError> {
    let folder = guid_to_db(id);
    let name = Path::new(location)
        .file_name()
        .and_then(|v| v.to_str())
        .unwrap_or(location);
    let mut sql = Sql::new(concat!(
        r#"INSERT INTO "BaseItems" (
                "Id", "Type", "Name", "SortName", "CleanName", "Path", "ParentId", "TopParentId",
                "PresentationUniqueKey", "DateCreated", "DateModified", "DateLastSaved",
                "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat", "IsSeries", "IsVirtualItem",
                "UnratedType", "#,
        crate::item_persistence_service::unset_columns!(),
        r#"
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?1, ?8, ?9, ?10, ?11, 1, 0, 0, 0, 0, 0, 0, ?12, "#,
        crate::item_persistence_service::unset_values!(),
        r#")
            ON CONFLICT("Id") DO NOTHING"#
    ));
    sql.bind(Value::Text(folder.clone()));
    sql.bind(Value::Text(
        stored_type_name(BaseItemKind::Folder)
            .unwrap_or_default()
            .to_owned(),
    ));
    sql.bind(Value::Text(name.to_owned()));
    sql.bind(Value::Text(crate::kinds::saved_sort_name(
        BaseItemKind::Folder,
        name,
        None,
    )));
    sql.bind(Value::Text(crate::text_util::get_clean_value(name)));
    sql.bind(Value::Text(location.to_owned()));
    match aggregate {
        Some(aggregate) => sql.bind(Value::Text(aggregate.to_owned())),
        None => sql.bind_typed(Value::Null, "text"),
    };
    sql.bind(Value::Text(id.simple().to_string()));
    sql.bind(Value::Text(datetime_to_db(dates.0)));
    sql.bind(Value::Text(datetime_to_db(dates.1)));
    sql.bind(Value::Text(datetime_to_db(Utc::now())));
    sql.bind(Value::Text(
        crate::item_persistence_service::unrated_type_name(BaseItemKind::Folder),
    ));
    connection
        .execute(&sql)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    if let Some(aggregate) = aggregate {
        let mut sql = Sql::new(insert_or_ignore(
            r#"INTO "AncestorIds" ("ItemId", "ParentItemId") VALUES (?, ?)"#,
            connection.dialect(),
        ));
        sql.bind(Value::Text(folder));
        sql.bind(Value::Text(aggregate.to_owned()));
        connection
            .execute(&sql)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
    }
    Ok(())
}

/// A `Folder` row kept for a library location that no scan has reached yet
/// (`ValidateTopLibraryFolders`, which `AddVirtualFolder` runs before its
/// background scan), stored at `location`. A row already under `id` stays.
pub(crate) async fn insert_location_folder(
    db: &Database,
    id: Uuid,
    aggregate: Option<Uuid>,
    location: &str,
    dates: (DateTime<Utc>, DateTime<Utc>),
) -> Result<(), ServiceError> {
    let aggregate = aggregate.map(guid_to_db);
    let mut tx = db
        .begin()
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    ensure_location(&mut tx, id, aggregate.as_deref(), location, dates).await?;
    tx.commit()
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))
}

/// A folder row as a library lookup needs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FolderRow {
    /// The stored id.
    pub(crate) id: String,
    /// The stored path, which an adopted row keeps in its token form.
    pub(crate) path: Option<String>,
    /// The stored name.
    pub(crate) name: Option<String>,
}

/// Hydrates one [`FolderRow`] from a neutral row.
fn folder_row(row: &DbRow) -> FolderRow {
    FolderRow {
        id: row.text("Id").unwrap_or_default().to_owned(),
        path: row.text("Path").map(str::to_owned),
        name: row.text("Name").map(str::to_owned),
    }
}

/// `RootFolder.Children.OfType<Folder>()`: the aggregate root's child folders
/// in `SortName` order, the order `Folder.GetCachedChildren` reads them in.
/// A `CollectionFolder` is no physical child of the root: one stored there is
/// left out, so it can never be taken for a library's location.
pub(crate) async fn root_child_folders(
    db: &Database,
    aggregate: Uuid,
) -> Result<Vec<FolderRow>, ServiceError> {
    let mut connection = db
        .acquire()
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    // SQLite's insertion order is `rowid`; PostgreSQL has none, so the id
    // stands in as the stable tie-break (`PG-09`).
    let order = match connection.dialect() {
        DbDialect::Sqlite => "rowid",
        DbDialect::Postgres => r#""Id""#,
    };
    let mut sql = Sql::new(format!(
        r#"SELECT "Id", "Path", "Name" FROM "BaseItems"
           WHERE "ParentId" = ?1 AND "IsFolder" = 1 AND "Type" <> ?2
           ORDER BY "SortName", {order}"#
    ));
    sql.bind(Value::Text(guid_to_db(aggregate)));
    sql.bind(Value::Text(
        stored_type_name(BaseItemKind::CollectionFolder)
            .unwrap_or_default()
            .to_owned(),
    ));
    let rows = connection
        .fetch_all(&sql)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    Ok(rows.iter().map(folder_row).collect())
}

/// The oldest `kind` row stored at `path` or at its `%AppDataPath%` spelling
/// `token`.
pub(crate) async fn folder_at(
    db: &Database,
    kind: BaseItemKind,
    path: &str,
    token: &str,
) -> Result<Option<FolderRow>, ServiceError> {
    let mut connection = db
        .acquire()
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    // The oldest row wins. SQLite orders by rowid; PostgreSQL has none, so it
    // orders by the id, which is as stable and unique.
    let order = match connection.dialect() {
        DbDialect::Sqlite => "rowid",
        DbDialect::Postgres => r#""Id""#,
    };
    let mut read = Sql::new(format!(
        r#"SELECT "Id", "Path", "Name" FROM "BaseItems"
           WHERE "Path" IN (?1, ?2) AND "Type" = ?3 ORDER BY {order} LIMIT 1"#
    ));
    read.bind(Value::Text(path.to_owned()));
    read.bind(Value::Text(token.to_owned()));
    read.bind(Value::Text(
        stored_type_name(kind).unwrap_or_default().to_owned(),
    ));
    let rows = connection
        .fetch_all(&read)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    Ok(rows.first().map(folder_row))
}

/// The `kind` row stored under `id`.
pub(crate) async fn folder_of_kind(
    db: &Database,
    id: Uuid,
    kind: BaseItemKind,
) -> Result<Option<FolderRow>, ServiceError> {
    let mut connection = db
        .acquire()
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    let mut sql =
        Sql::new(r#"SELECT "Id", "Path", "Name" FROM "BaseItems" WHERE "Id" = ?1 AND "Type" = ?2"#);
    sql.bind(Value::Text(guid_to_db(id)));
    sql.bind(Value::Text(
        stored_type_name(kind).unwrap_or_default().to_owned(),
    ));
    let rows = connection
        .fetch_all(&sql)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    Ok(rows.first().map(folder_row))
}

/// Records `item`'s parent chain as its ancestors: `parent`, then each
/// `ParentId` above it up to the root, what `BaseItem.GetParents` walks
/// (`BaseItem.cs:1116-1126`). It is all of `GetAncestorIds` for an item with no
/// collection folders, such as a playlist under the Playlists folder. A link
/// to a row that does not exist is skipped, as a key to it could not be stored.
pub(crate) async fn add_parent_chain_in(
    connection: &mut dyn DbExec,
    item: Uuid,
    parent: Uuid,
) -> Result<(), ServiceError> {
    let dialect = connection.dialect();
    let mut sql = Sql::new(format!(
        r#"WITH RECURSIVE "chain"("ParentItemId") AS (
               SELECT ?2
               UNION
               SELECT p."ParentId" FROM "chain" c
                 JOIN "BaseItems" p ON p."Id" = c."ParentItemId"
                WHERE p."ParentId" IS NOT NULL)
           {}"#,
        insert_or_ignore(
            r#"INTO "AncestorIds" ("ItemId", "ParentItemId")
               SELECT ?1, "ParentItemId" FROM "chain"
                WHERE "ParentItemId" IN (SELECT "Id" FROM "BaseItems")"#,
            dialect,
        )
    ));
    sql.bind(Value::Text(guid_to_db(item)));
    sql.bind(Value::Text(guid_to_db(parent)));
    connection
        .execute(&sql)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    Ok(())
}

/// Records `ancestors` for `item`: `GetAncestorIds`, its parents up to the root
/// and the libraries it belongs to. An ancestor with no row yet is skipped, as
/// a key to it could not be stored.
pub(crate) async fn add_ancestors_in(
    connection: &mut dyn DbExec,
    item: Uuid,
    ancestors: &[Uuid],
) -> Result<(), ServiceError> {
    let dialect = connection.dialect();
    for ancestor in ancestors {
        let mut sql = Sql::new(insert_or_ignore(
            r#"INTO "AncestorIds" ("ItemId", "ParentItemId")
               SELECT ?1, "Id" FROM "BaseItems" WHERE "Id" = ?2"#,
            dialect,
        ));
        sql.bind(Value::Text(guid_to_db(item)));
        sql.bind(Value::Text(guid_to_db(*ancestor)));
        connection
            .execute(&sql)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
    }
    Ok(())
}

/// What [`merge_into_location`] moves a retired container's content onto.
#[derive(Debug, Clone, Copy)]
pub(crate) struct LocationTarget {
    /// The `Folder` row of the library's location, which takes the children.
    pub(crate) folder: Uuid,
    /// The aggregate root, an ancestor of everything under the location.
    pub(crate) aggregate: Uuid,
    /// The library's `CollectionFolder`, which takes the row's own user data
    /// and images.
    pub(crate) library: Uuid,
}

/// Moves what hangs off the retired container `old` onto a library's location
/// and deletes it, in one transaction: a failure anywhere leaves every row as
/// it was. Returns how many items moved.
///
/// Everything is re-aimed before the `DELETE`, so its `ON DELETE CASCADE` keys
/// have nothing left to take: a child's `ParentId` and `TopParentId`, and for
/// each item below `old`, its ancestors become the location, the root and the
/// library, as `GetAncestorIds` gives them to an item of that library. A
/// child that carries no ancestor row, which a box set an older Ferrofin
/// created does not, gets them too. An image of a type the library has no
/// image of moves to it; one it already has goes with `old`.
pub(crate) async fn merge_into_location(
    db: &Database,
    old: Uuid,
    target: LocationTarget,
) -> Result<u64, ServiceError> {
    let old_db = guid_to_db(old);
    let (folder, library) = (guid_to_db(target.folder), guid_to_db(target.library));
    // A boot repair: the previous version may be writing (CONTRIBUTING.md).
    let mut tx = db
        .begin_write()
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    for ancestor in [target.folder, target.aggregate, target.library] {
        let mut sql = Sql::new(insert_or_ignore(
            r#"INTO "AncestorIds" ("ItemId", "ParentItemId")
               SELECT below."Id", ?2 FROM (
                   SELECT "Id" FROM "BaseItems" WHERE "ParentId" = ?1
                   UNION SELECT "ItemId" FROM "AncestorIds" WHERE "ParentItemId" = ?1
               ) below WHERE below."Id" <> ?2"#,
            tx.dialect(),
        ));
        sql.bind(Value::Text(old_db.clone()));
        sql.bind(Value::Text(guid_to_db(ancestor)));
        tx.execute(&sql)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
    }
    let mut update = Sql::new(r#"UPDATE "BaseItems" SET "ParentId" = ?2 WHERE "ParentId" = ?1"#);
    update.bind(Value::Text(old_db.clone()));
    update.bind(Value::Text(folder.clone()));
    let moved = tx
        .execute(&update)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    let mut update =
        Sql::new(r#"UPDATE "BaseItems" SET "TopParentId" = ?2 WHERE "TopParentId" = ?1"#);
    update.bind(Value::Text(old_db.clone()));
    update.bind(Value::Text(folder.clone()));
    tx.execute(&update)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    let mut delete =
        Sql::new(r#"DELETE FROM "AncestorIds" WHERE "ParentItemId" = ?1 OR "ItemId" = ?1"#);
    delete.bind(Value::Text(old_db.clone()));
    tx.execute(&delete)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    move_user_data_in(&mut tx, &old_db, &library).await?;
    let mut update = Sql::new(
        r#"UPDATE "BaseItemImageInfos" SET "ItemId" = ?2
           WHERE "ItemId" = ?1 AND "ImageType" NOT IN
               (SELECT "ImageType" FROM "BaseItemImageInfos" WHERE "ItemId" = ?2)"#,
    );
    update.bind(Value::Text(old_db.clone()));
    update.bind(Value::Text(library.clone()));
    tx.execute(&update)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    let mut delete = Sql::new(r#"DELETE FROM "BaseItems" WHERE "Id" = ?1"#);
    delete.bind(Value::Text(old_db.clone()));
    tx.execute(&delete)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    tx.commit()
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    db.invalidate_libraries();
    Ok(moved)
}

/// Moves `old`'s user data onto `new` on either backend: the neutral-executor
/// form of `item_persistence_service::move_user_data`, whose SQLite-typed
/// signature cannot serve this transaction. Rows the target already has for a
/// user stay; the retention date is dropped, as there.
async fn move_user_data_in(
    connection: &mut dyn DbExec,
    old: &str,
    new: &str,
) -> Result<(), ServiceError> {
    if old == new {
        return Ok(());
    }
    let mut sql = Sql::new(
        r#"WITH incoming AS MATERIALIZED (
            SELECT * FROM "UserData" old WHERE "ItemId" = ?1
            AND NOT EXISTS (SELECT 1 FROM "UserData" current
                WHERE current."ItemId" = ?2 AND current."UserId" = old."UserId")
        )
        INSERT INTO "UserData" (
            "ItemId", "UserId", "CustomDataKey", "AudioStreamIndex", "IsFavorite",
            "LastPlayedDate", "Likes", "PlayCount", "PlaybackPositionTicks",
            "Played", "Rating", "RetentionDate", "SubtitleStreamIndex")
        SELECT ?2, "UserId", CASE WHEN "CustomDataKey" = lower(?1) THEN lower(?2)
                                 ELSE "CustomDataKey" END,
            "AudioStreamIndex", "IsFavorite", "LastPlayedDate", "Likes", "PlayCount",
            "PlaybackPositionTicks", "Played", "Rating", NULL, "SubtitleStreamIndex"
        FROM incoming WHERE true
        ON CONFLICT("ItemId", "UserId", "CustomDataKey") DO NOTHING"#,
    );
    sql.bind(Value::Text(old.to_owned()));
    sql.bind(Value::Text(new.to_owned()));
    connection
        .execute(&sql)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    let mut delete = Sql::new(r#"DELETE FROM "UserData" WHERE "ItemId" = ?1"#);
    delete.bind(Value::Text(old.to_owned()));
    connection
        .execute(&delete)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    Ok(())
}

/// Test-only: the ancestors stored for `item`, sorted.
#[cfg(test)]
pub(crate) async fn ancestors_of(db: &Database, item: Uuid) -> Vec<String> {
    sqlx::query_scalar(r#"SELECT "ParentItemId" FROM "AncestorIds" WHERE "ItemId" = ?1 ORDER BY 1"#)
        .bind(guid_to_db(item))
        .fetch_all(db.pool())
        .await
        .expect("ancestors")
}

/// Test-only: makes every delete of a `BaseItems` row fail while `on`.
#[cfg(test)]
pub(crate) async fn fail_item_deletes(db: &Database, on: bool) {
    let sql = if on {
        r#"CREATE TRIGGER "fail_delete" BEFORE DELETE ON "BaseItems"
           BEGIN SELECT RAISE(ABORT, 'disk full'); END"#
    } else {
        r#"DROP TRIGGER "fail_delete""#
    };
    sqlx::query(sql)
        .execute(db.writer())
        .await
        .expect("trigger");
}

/// Test-only: the items `user` has user data on.
#[cfg(test)]
pub(crate) async fn user_data_items(db: &Database, user: Uuid) -> Vec<String> {
    sqlx::query_scalar(r#"SELECT "ItemId" FROM "UserData" WHERE "UserId" = ?1 ORDER BY 1"#)
        .bind(guid_to_db(user))
        .fetch_all(db.pool())
        .await
        .expect("user data")
}

/// Test-only: makes every change of a `BaseItems` row's id fail while `on`.
#[cfg(test)]
pub(crate) async fn fail_item_rekeys(db: &Database, on: bool) {
    let sql = if on {
        r#"CREATE TRIGGER "fail_rekey" BEFORE UPDATE OF "Id" ON "BaseItems"
           BEGIN SELECT RAISE(ABORT, 'disk full'); END"#
    } else {
        r#"DROP TRIGGER "fail_rekey""#
    };
    sqlx::query(sql)
        .execute(db.writer())
        .await
        .expect("trigger");
}

/// Test-only: a `LinkedChildren` row, `parent` holding `child`.
#[cfg(test)]
pub(crate) async fn link_child(db: &Database, parent: Uuid, child: Uuid) {
    sqlx::query(
        r#"INSERT INTO "LinkedChildren" ("ParentId", "SortOrder", "ChildId", "ChildType")
           VALUES (?1, 0, ?2, 0)"#,
    )
    .bind(guid_to_db(parent))
    .bind(guid_to_db(child))
    .execute(db.writer())
    .await
    .expect("link");
}

/// Test-only: every `LinkedChildren` row as `(ParentId, ChildId)`, those of
/// `last` last.
#[cfg(test)]
pub(crate) async fn linked_children(db: &Database, last: Uuid) -> Vec<(String, String)> {
    sqlx::query_as(r#"SELECT "ParentId", "ChildId" FROM "LinkedChildren" ORDER BY "ParentId" = ?1"#)
        .bind(guid_to_db(last))
        .fetch_all(db.pool())
        .await
        .expect("links")
}

/// Test-only: `parent`'s `LinkedChildren` rows as `(ChildId, SortOrder)`, in
/// `SortOrder`.
#[cfg(test)]
pub(crate) async fn linked_children_in_order(db: &Database, parent: Uuid) -> Vec<(String, i64)> {
    sqlx::query_as(
        r#"SELECT "ChildId", "SortOrder" FROM "LinkedChildren"
           WHERE "ParentId" = ?1 ORDER BY "SortOrder""#,
    )
    .bind(guid_to_db(parent))
    .fetch_all(db.pool())
    .await
    .expect("links")
}

/// Test-only: marks every user's row of `item` a favourite.
#[cfg(test)]
pub(crate) async fn favourite_item(db: &Database, item: Uuid) {
    sqlx::query(r#"UPDATE "UserData" SET "IsFavorite" = 1 WHERE "ItemId" = ?1"#)
        .bind(guid_to_db(item))
        .execute(db.writer())
        .await
        .expect("favourite");
}

/// Test-only: `item`'s one user-data row as `(CustomDataKey, IsFavorite,
/// Played)`.
#[cfg(test)]
pub(crate) async fn user_data_row(db: &Database, item: Uuid) -> (String, bool, bool) {
    sqlx::query_as(
        r#"SELECT "CustomDataKey", "IsFavorite", "Played" FROM "UserData" WHERE "ItemId" = ?1"#,
    )
    .bind(guid_to_db(item))
    .fetch_one(db.pool())
    .await
    .expect("user data")
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone as _;
    use ferrofin_db::executor::DbConnection;

    use super::*;
    use crate::test_support::{fetch_item, save_item, seed_named_item, test_db};

    /// gl-1581: a legacy child of a library stored tokenised under the data
    /// directory (a recording) is matched to its resolved location by its
    /// expanded path, and the location folder it moves under is stored the
    /// way every save stores it, its id still the one the resolved location
    /// derives.
    #[tokio::test]
    async fn preserve_children_matches_a_tokenised_child_to_its_location() {
        let db = test_db().await;
        let tmp = tempfile::tempdir().expect("tempdir");
        let paths = crate::app_paths::test_paths(tmp.path());
        let data = ferrofin_traits::system::ServerApplicationPaths::data_path(&*paths);
        let expander =
            crate::virtual_paths::VirtualPathExpander::from_paths(std::sync::Arc::clone(&paths));
        let location = format!("{data}/livetv/recordings");
        let (aggregate, library, child) = (
            Uuid::from_u128(0xA66),
            Uuid::from_u128(0xCF1),
            Uuid::from_u128(0xC41),
        );
        seed_named_item(&db, aggregate, BaseItemKind::AggregateFolder, "root").await;
        seed_named_item(&db, library, BaseItemKind::CollectionFolder, "Recs").await;
        seed_named_item(&db, child, BaseItemKind::Movie, "Rec").await;
        let mut row = fetch_item(&db, library).await;
        row.data = Some(serde_json::json!({ "PhysicalLocationsList": [location] }).to_string());
        save_item(&db, &row).await;
        let mut row = fetch_item(&db, child).await;
        row.parent_id = Some(guid_to_db(library));
        row.path = Some("%AppDataPath%/livetv/recordings/Rec/Rec.ts".to_owned());
        save_item(&db, &row).await;

        let mode = IdDerivation::LegacyLowercase;
        preserve_children(&db, library, aggregate, &mode, &expander)
            .await
            .expect("preserved");
        let folder = derive_item_id_with(&mode, BaseItemKind::Folder, &location).expect("id");
        assert_eq!(
            fetch_item(&db, child).await.parent_id,
            Some(guid_to_db(folder)),
            "the child moves under its location's folder"
        );
        assert_eq!(
            fetch_item(&db, folder).await.path.as_deref(),
            Some("%AppDataPath%/livetv/recordings")
        );
    }

    /// Seeds one minimal `BaseItems` row through the neutral executor.
    #[allow(clippy::too_many_arguments)] // one argument per stored column read back
    async fn seed_item(
        connection: &mut DbConnection,
        id: Uuid,
        kind: BaseItemKind,
        is_folder: bool,
        name: Option<&str>,
        sort_name: Option<&str>,
        path: Option<&str>,
        parent: Option<Uuid>,
        top_parent: Option<Uuid>,
        data: Option<&str>,
    ) {
        let mut insert = Sql::new(
            r#"INSERT INTO "BaseItems"
               ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
                "IsSeries", "IsVirtualItem", "Type", "Name", "SortName", "Path",
                "ParentId", "TopParentId", "Data")
               VALUES (?, ?, 0, 0, 0, 0, 0, 0, ?, ?, ?, ?, ?, ?, ?)"#,
        );
        insert.bind(Value::Text(guid_to_db(id)));
        insert.bind(Value::Integer(i64::from(i32::from(is_folder))));
        insert.bind(Value::Text(
            stored_type_name(kind).unwrap_or_default().to_owned(),
        ));
        for value in [name, sort_name, path] {
            match value {
                Some(value) => insert.bind(Value::Text(value.to_owned())),
                None => insert.bind_typed(Value::Null, "text"),
            };
        }
        for value in [parent, top_parent] {
            match value {
                Some(value) => insert.bind(Value::Text(guid_to_db(value))),
                None => insert.bind_typed(Value::Null, "text"),
            };
        }
        match data {
            Some(data) => insert.bind(Value::Text(data.to_owned())),
            None => insert.bind_typed(Value::Null, "text"),
        };
        connection.execute(&insert).await.expect("seed item");
    }

    /// `(ParentId, TopParentId, Path)` of `id`, if its row is there.
    async fn read_item(
        connection: &mut DbConnection,
        id: Uuid,
    ) -> Option<(Option<String>, Option<String>, Option<String>)> {
        let mut select =
            Sql::new(r#"SELECT "ParentId", "TopParentId", "Path" FROM "BaseItems" WHERE "Id" = ?"#);
        select.bind(Value::Text(guid_to_db(id)));
        let rows = connection.fetch_all(&select).await.expect("read item");
        rows.first().map(|row| {
            (
                row.text("ParentId").map(str::to_owned),
                row.text("TopParentId").map(str::to_owned),
                row.text("Path").map(str::to_owned),
            )
        })
    }

    /// The ancestors stored for `id`, sorted.
    async fn read_ancestors(connection: &mut DbConnection, id: Uuid) -> Vec<String> {
        let mut select =
            Sql::new(r#"SELECT "ParentItemId" FROM "AncestorIds" WHERE "ItemId" = ? ORDER BY 1"#);
        select.bind(Value::Text(guid_to_db(id)));
        connection
            .fetch_all(&select)
            .await
            .expect("read ancestors")
            .iter()
            .filter_map(|row| row.text("ParentItemId").map(str::to_owned))
            .collect()
    }

    /// Runs every ported function against `db` and returns labelled
    /// observations, so the two backends can be compared.
    #[allow(clippy::too_many_lines)] // one linear scenario over the repository
    async fn exercise_library_structure(db: &Database) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        let mut note = |label: &str, value: String| out.push(format!("{label}: {value}"));
        let (agg, f1, f2, cf_root, movie) = (
            Uuid::from_u128(0x1001),
            Uuid::from_u128(0x1002),
            Uuid::from_u128(0x1003),
            Uuid::from_u128(0x1004),
            Uuid::from_u128(0x1005),
        );
        let mut connection = db.acquire_writer().await.expect("writer");
        seed_item(
            &mut connection,
            agg,
            BaseItemKind::AggregateFolder,
            true,
            Some("root"),
            Some("root"),
            None,
            None,
            None,
            None,
        )
        .await;
        seed_item(
            &mut connection,
            f1,
            BaseItemKind::Folder,
            true,
            Some("B"),
            Some("b"),
            Some("/media/b"),
            Some(agg),
            Some(agg),
            None,
        )
        .await;
        seed_item(
            &mut connection,
            f2,
            BaseItemKind::Folder,
            true,
            Some("A"),
            Some("a"),
            Some("/media/a"),
            Some(agg),
            Some(agg),
            None,
        )
        .await;
        seed_item(
            &mut connection,
            cf_root,
            BaseItemKind::CollectionFolder,
            true,
            Some("C"),
            Some("c"),
            Some("/media/c"),
            Some(agg),
            Some(agg),
            None,
        )
        .await;
        seed_item(
            &mut connection,
            movie,
            BaseItemKind::Movie,
            false,
            Some("M"),
            Some("m"),
            Some("/media/m"),
            Some(agg),
            Some(agg),
            None,
        )
        .await;
        drop(connection);

        // Folder lookups: the collection folder and the movie are no root
        // child folders, and SortName order is kept.
        let roots = root_child_folders(db, agg).await.expect("root folders");
        note(
            "root folders",
            format!(
                "{:?}",
                roots
                    .iter()
                    .map(|row| (row.id.clone(), row.path.clone(), row.name.clone()))
                    .collect::<Vec<_>>()
            ),
        );
        let by_kind = folder_of_kind(db, f1, BaseItemKind::Folder)
            .await
            .expect("folder of kind");
        note("folder of kind", format!("{by_kind:?}"));
        let wrong_kind = folder_of_kind(db, f1, BaseItemKind::Movie)
            .await
            .expect("wrong kind");
        note("wrong kind is none", format!("{}", wrong_kind.is_none()));
        let at_token = folder_at(db, BaseItemKind::Folder, "/nope", "/media/b")
            .await
            .expect("folder at token");
        note(
            "folder at token",
            format!("{}", at_token.is_some_and(|row| row.id == guid_to_db(f1))),
        );

        // Location folders: an existing row stays, with or without a parent.
        let (loc1, loc2) = (Uuid::from_u128(0x1010), Uuid::from_u128(0x1011));
        let dates = (
            Utc.with_ymd_and_hms(2026, 1, 2, 3, 0, 0)
                .single()
                .expect("a valid instant"),
            Utc.with_ymd_and_hms(2026, 1, 2, 4, 0, 0)
                .single()
                .expect("a valid instant"),
        );
        for _ in 0..2 {
            insert_location_folder(db, loc1, Some(agg), "/media/lib1", dates)
                .await
                .expect("insert location");
        }
        insert_location_folder(db, loc2, None, "/media/lib2", dates)
            .await
            .expect("insert orphan location");
        let mut connection = db.acquire().await.expect("acquire");
        note(
            "loc1 fields",
            format!("{:?}", read_item(&mut connection, loc1).await),
        );
        note(
            "loc2 fields",
            format!("{:?}", read_item(&mut connection, loc2).await),
        );
        note(
            "loc1 ancestors",
            format!("{:?}", read_ancestors(&mut connection, loc1).await),
        );
        note(
            "loc2 ancestors",
            format!("{:?}", read_ancestors(&mut connection, loc2).await),
        );
        drop(connection);

        // Preservation: a library child and its grandchild move under the
        // folder derived from their location, ancestors included.
        let tmp = tempfile::tempdir().expect("tempdir");
        let paths = crate::app_paths::test_paths(tmp.path());
        let expander =
            crate::virtual_paths::VirtualPathExpander::from_paths(std::sync::Arc::clone(&paths));
        let (library, child, grandchild) = (
            Uuid::from_u128(0x1020),
            Uuid::from_u128(0x1021),
            Uuid::from_u128(0x1022),
        );
        let location = "/media/recordings-libstruct";
        let data = serde_json::json!({ "PhysicalLocationsList": [location] }).to_string();
        let mut connection = db.acquire_writer().await.expect("writer");
        seed_item(
            &mut connection,
            library,
            BaseItemKind::CollectionFolder,
            true,
            Some("Recs"),
            Some("recs"),
            None,
            Some(agg),
            Some(agg),
            Some(&data),
        )
        .await;
        seed_item(
            &mut connection,
            child,
            BaseItemKind::Movie,
            false,
            Some("Rec"),
            Some("rec"),
            Some("/media/recordings-libstruct/Rec/Rec.ts"),
            Some(library),
            Some(library),
            None,
        )
        .await;
        seed_item(
            &mut connection,
            grandchild,
            BaseItemKind::Movie,
            false,
            Some("Sub"),
            Some("sub"),
            None,
            Some(child),
            Some(library),
            None,
        )
        .await;
        drop(connection);
        let mode = IdDerivation::LegacyLowercase;
        preserve_children(db, library, agg, &mode, &expander)
            .await
            .expect("preserved");
        let folder = derive_item_id_with(&mode, BaseItemKind::Folder, location).expect("id");
        let mut connection = db.acquire().await.expect("acquire");
        note(
            "child fields",
            format!("{:?}", read_item(&mut connection, child).await),
        );
        note(
            "grandchild fields",
            format!("{:?}", read_item(&mut connection, grandchild).await),
        );
        note(
            "folder fields",
            format!("{:?}", read_item(&mut connection, folder).await),
        );
        note(
            "child ancestors",
            format!("{:?}", read_ancestors(&mut connection, child).await),
        );
        drop(connection);

        // The merge: the retired container's child, user data and one image
        // move; an image type the library already has does not.
        let (old, fold, lib, mchild, user) = (
            Uuid::from_u128(0x1030),
            Uuid::from_u128(0x1031),
            Uuid::from_u128(0x1032),
            Uuid::from_u128(0x1033),
            Uuid::from_u128(0x1034),
        );
        let mut connection = db.acquire_writer().await.expect("writer");
        seed_item(
            &mut connection,
            old,
            BaseItemKind::Folder,
            true,
            Some("Old"),
            Some("old"),
            None,
            Some(agg),
            Some(agg),
            None,
        )
        .await;
        seed_item(
            &mut connection,
            fold,
            BaseItemKind::Folder,
            true,
            Some("Fold"),
            Some("fold"),
            Some("/media/fold"),
            Some(agg),
            Some(agg),
            None,
        )
        .await;
        seed_item(
            &mut connection,
            lib,
            BaseItemKind::CollectionFolder,
            true,
            Some("Lib"),
            Some("lib"),
            None,
            Some(agg),
            Some(agg),
            None,
        )
        .await;
        seed_item(
            &mut connection,
            mchild,
            BaseItemKind::Movie,
            false,
            Some("Kid"),
            Some("kid"),
            Some("/media/kid"),
            Some(old),
            Some(old),
            None,
        )
        .await;
        let mut insert_user = Sql::new(
            r#"INSERT INTO "Users"
               ("Id", "AuthenticationProviderId", "DisplayCollectionsView", "DisplayMissingEpisodes",
                "EnableAutoLogin", "EnableLocalPassword", "EnableNextEpisodeAutoPlay",
                "EnableUserPreferenceAccess", "HidePlayedInLatest", "InternalId",
                "InvalidLoginAttemptCount", "MaxActiveSessions", "MustUpdatePassword",
                "PasswordResetProviderId", "PlayDefaultAudioTrack", "RememberAudioSelections",
                "RememberSubtitleSelections", "RowVersion", "SubtitleMode", "SyncPlayAccess", "Username", "NormalizedUsername")
               VALUES (?, 'Default', 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 'Default', 0, 0, 0, 0, 0, 0, ?, ?)"#,
        );
        insert_user.bind(Value::Text(guid_to_db(user)));
        insert_user.bind(Value::Text("qa-libstruct".to_owned()));
        insert_user.bind(Value::Text("qa-libstruct".to_owned()));
        connection.execute(&insert_user).await.expect("user");
        let mut insert_data = Sql::new(
            r#"INSERT INTO "UserData"
               ("ItemId", "UserId", "CustomDataKey", "IsFavorite", "PlayCount",
                "PlaybackPositionTicks", "Played")
               VALUES (?, ?, 'customkey', 0, 0, 0, 0)"#,
        );
        insert_data.bind(Value::Text(guid_to_db(old)));
        insert_data.bind(Value::Text(guid_to_db(user)));
        connection.execute(&insert_data).await.expect("user data");
        for (image_id, item, image_type) in [
            ("img-old-1", old, 1_i64),
            ("img-old-2", old, 2),
            ("img-lib-2", lib, 2),
        ] {
            let mut insert_image = Sql::new(
                r#"INSERT INTO "BaseItemImageInfos"
                   ("Id", "Height", "ImageType", "ItemId", "Path", "Width")
                   VALUES (?, 1, ?, ?, '/img.png', 1)"#,
            );
            insert_image.bind(Value::Text(image_id.to_owned()));
            insert_image.bind(Value::Integer(image_type));
            insert_image.bind(Value::Text(guid_to_db(item)));
            connection.execute(&insert_image).await.expect("image");
        }
        drop(connection);

        let moved = merge_into_location(
            db,
            old,
            LocationTarget {
                folder: fold,
                aggregate: agg,
                library: lib,
            },
        )
        .await
        .expect("merged");
        note("moved", format!("{moved}"));
        let mut connection = db.acquire().await.expect("acquire");
        note(
            "merged child fields",
            format!("{:?}", read_item(&mut connection, mchild).await),
        );
        note(
            "old is gone",
            format!("{}", read_item(&mut connection, old).await.is_none()),
        );
        note(
            "merged child ancestors",
            format!("{:?}", read_ancestors(&mut connection, mchild).await),
        );
        note(
            "old ancestors",
            format!("{:?}", read_ancestors(&mut connection, old).await),
        );
        let mut select = Sql::new(
            r#"SELECT "ItemId", "CustomDataKey" FROM "UserData" WHERE "UserId" = ? ORDER BY 1"#,
        );
        select.bind(Value::Text(guid_to_db(user)));
        let user_data: Vec<(Option<String>, Option<String>)> = connection
            .fetch_all(&select)
            .await
            .expect("read user data")
            .iter()
            .map(|row| {
                (
                    row.text("ItemId").map(str::to_owned),
                    row.text("CustomDataKey").map(str::to_owned),
                )
            })
            .collect();
        note("moved user data", format!("{user_data:?}"));
        let mut select = Sql::new(
            r#"SELECT "ImageType" FROM "BaseItemImageInfos" WHERE "ItemId" = ? ORDER BY "ImageType""#,
        );
        select.bind(Value::Text(guid_to_db(lib)));
        let image_types: Vec<Option<i64>> = connection
            .fetch_all(&select)
            .await
            .expect("read images")
            .iter()
            .map(|row| row.integer("ImageType"))
            .collect();
        note("library image types", format!("{image_types:?}"));

        out
    }

    /// The ported repository answers the same on SQLite and PostgreSQL. The
    /// PostgreSQL leg runs only when `FERROFIN_TEST_DATABASE_URL` is set.
    #[tokio::test]
    async fn library_structure_runs_on_both_backends() {
        let sqlite = test_db().await;
        let expected = exercise_library_structure(&sqlite).await;
        assert!(
            expected
                .iter()
                .any(|line| line.starts_with("root folders: [(")),
            "the root folders were read: {expected:?}"
        );
        assert!(
            expected.contains(&"moved: 1".to_owned()),
            "the merge moved the child: {expected:?}"
        );

        let Some(test) = crate::postgres_backend_tests::PostgresTest::new().await else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
            return;
        };
        let actual = exercise_library_structure(&test.db).await;
        test.cleanup().await;
        assert_eq!(
            expected, actual,
            "the structure store answers the same on both"
        );
    }
}
