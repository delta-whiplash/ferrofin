//! One-shot consolidation of localized `UserView` rows onto their
//! name-independent ids — the port of Jellyfin 12.0's
//! `Jellyfin.Server/Migrations/Routines/20260825200000_ConsolidateLocalizedUserViews.cs`.
//!
//! Up to 10.11 `LibraryManager.GetNamedView(name, viewType, sortName)` derived
//! a named view's id from `path + "_namedview_" + name`, where `name` is the
//! **localized** display string ("Live TV", "TV en direct", "ライブTV"). A
//! translation update or a change of UI culture therefore minted a fresh view
//! and left every channel and program parented to one nothing looks up any
//! more. 12.0 derives the id from the view *type* instead
//! (`LibraryManager.cs:2997`), and this routine moves whatever the old views
//! accumulated onto that canonical id: children, ancestor rows, per-user
//! display preferences and the `OrderedViews`/`MyMediaExcludes` lists.
//!
//! Ferrofin runs it as a boot repair keyed [`USER_VIEWS_CONSOLIDATED_META_KEY`]
//! in `FerrofinMeta` — once per database, retried on the next boot if it
//! fails (the marker is written inside the same transaction as the moves).
//!
//! Where Ferrofin's view storage differs from what the C# assumes:
//!
//! - a `UserView`'s `ViewType` is not a column but the `ViewType` member of the
//!   `BaseItems.Data` JSON blob (the way both Ferrofin and Jellyfin persist it;
//!   `dto_service` reads the same key). A view whose blob carries no parseable
//!   `ViewType` is the C# `!ViewType.HasValue` case and is skipped;
//! - the C# `Path.GetFileName` splits on the platform separator only; a
//!   database adopted from a Windows Jellyfin stores `…\views\livetv`, so the
//!   last folder is taken after **either** separator, the stance every other
//!   view-path match in this crate takes.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};

use ferrofin_db::Database;
use ferrofin_db::dialect::{Sql, insert_or_ignore};
use ferrofin_db::entities::base_items::BaseItemEntity;
use ferrofin_db::enums::PreferenceKind;
use ferrofin_db::executor::DbExec;
use ferrofin_db::store::{guid_to_db, opt_datetime_to_db};
use ferrofin_db::transfer::Value as DbValue;
use ferrofin_model::data::BaseItemKind;
use ferrofin_traits::error::ServiceError;
use uuid::Uuid;

use crate::item_type_lookup::{self, IdDerivation, stored_type_name};

/// The `FerrofinMeta` key recording that the consolidation has run.
pub const USER_VIEWS_CONSOLIDATED_META_KEY: &str = "user_views_consolidated_v12";

/// The directory a type-wide named view lives in — C# `Path.Combine(
/// InternalMetadataPath, "views", GetValidFilename(viewType.ToString()))`
/// (`LibraryManager.cs:2991-2994`).
#[must_use]
pub fn named_view_path(metadata_path: &Path, view_type: &str) -> PathBuf {
    metadata_path
        .join("views")
        .join(item_type_lookup::valid_filename(view_type))
}

/// The name-independent id of the type-wide named view for `view_type` —
/// `GetNewItemId(path + "_namedview_" + viewType.ToString(), typeof(UserView))`
/// (`LibraryManager.cs:2997`), which is also what
/// `ConsolidateLocalizedUserViews` computes as the canonical id.
///
/// `GetNewItemIdInternal` strips the program-data path before hashing, so the
/// id is the same on two servers with different data directories.
#[must_use]
pub fn named_view_id(mode: &IdDerivation, metadata_path: &Path, view_type: &str) -> Option<Uuid> {
    named_view_id_at(mode, &named_view_path(metadata_path, view_type), view_type)
}

/// [`named_view_id`] over an already-built view directory.
#[must_use]
pub fn named_view_id_at(mode: &IdDerivation, view_path: &Path, view_type: &str) -> Option<Uuid> {
    item_type_lookup::derive_item_id_with(
        mode,
        BaseItemKind::UserView,
        &format!("{}_namedview_{view_type}", view_path.to_string_lossy()),
    )
}

/// Consolidates every localized `UserView` onto its canonical id, once per
/// database. Returns the number of stale views dropped (`0` once the marker
/// is set).
///
/// Per `ViewType` group (`PerformAsync`): the candidates are the views whose
/// path's last folder is the type's valid filename — only the type-wide views
/// are named after it; the per-user and per-parent ones get a folder of their
/// own and carry no children to lose. The canonical id is [`named_view_id`];
/// every other candidate is stale and handed to `consolidate`.
///
/// # Errors
///
/// Returns a [`ServiceError`] when a query or the transaction fails; the
/// marker is written inside that transaction, so a failure retries on the
/// next boot.
pub async fn consolidate_localized_user_views(
    db: &Database,
    mode: &IdDerivation,
    metadata_path: &Path,
) -> Result<u64, ServiceError> {
    let done = db.meta_get(USER_VIEWS_CONSOLIDATED_META_KEY).await?;
    if done.as_deref() == Some("1") {
        return Ok(0);
    }

    // Reads before it writes: lock first (see `Database::begin_write`).
    let mut tx = db
        .begin_write()
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    let mut dropped = 0u64;
    for (view_type, group) in typed_views(&mut tx).await? {
        let folder = item_type_lookup::valid_filename(&view_type);
        let candidates: Vec<BaseItemEntity> = group
            .into_iter()
            .filter(|view| {
                view.path
                    .as_deref()
                    .and_then(last_folder)
                    .is_some_and(|last| last.eq_ignore_ascii_case(&folder))
            })
            .collect();
        if candidates.is_empty() {
            continue;
        }
        let path = metadata_path.join("views").join(&folder);
        let Some(canonical) = named_view_id_at(mode, &path, &view_type) else {
            continue;
        };
        let stale: Vec<&BaseItemEntity> = candidates
            .iter()
            .filter(|view| stored_id(view) != Some(canonical))
            .collect();
        if stale.is_empty() {
            continue;
        }
        // The id comes from the resolved path; the row stores it as upstream's
        // save does, through `ReverseVirtualPath` (`%MetadataPath%/views/…`).
        let stored_path = Path::new(
            crate::app_paths::FerrofinServerApplicationPaths::VIRTUAL_INTERNAL_METADATA_PATH,
        )
        .join("views")
        .join(&folder);
        dropped += consolidate(
            &mut tx,
            &view_type,
            &stored_path,
            canonical,
            &candidates,
            &stale,
        )
        .await?;
    }
    let mut marker = Sql::new(
        r#"INSERT INTO "FerrofinMeta" ("Key", "Value") VALUES (?1, '1')
           ON CONFLICT("Key") DO UPDATE SET "Value" = '1'"#,
    );
    marker.bind(DbValue::Text(USER_VIEWS_CONSOLIDATED_META_KEY.to_owned()));
    tx.execute(&marker)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    tx.commit()
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    Ok(dropped)
}

/// Every `UserView` row that has a `ViewType`, grouped by it — the C#
/// `GetItemList(IncludeItemTypes = [UserView]).Where(view => view.ViewType.HasValue)
/// .GroupBy(view => view.ViewType)`. Groups are keyed by the enum's own
/// (lowercase) name, which is what `viewType.ToString()` yields.
async fn typed_views(
    tx: &mut dyn DbExec,
) -> Result<BTreeMap<String, Vec<BaseItemEntity>>, ServiceError> {
    let Some(user_view) = stored_type_name(BaseItemKind::UserView) else {
        return Ok(BTreeMap::new());
    };
    let mut select = Sql::new(r#"SELECT * FROM "BaseItems" WHERE "Type" = ?1 ORDER BY "Id""#);
    select.bind(DbValue::Text(user_view.to_owned()));
    let db_rows = tx
        .fetch_all(&select)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    let rows: Vec<BaseItemEntity> = db_rows.iter().map(BaseItemEntity::from_db_row).collect();
    let mut groups: BTreeMap<String, Vec<BaseItemEntity>> = BTreeMap::new();
    for row in rows {
        if let Some(view_type) = view_type_of(row.data.as_deref()) {
            groups.entry(view_type).or_default().push(row);
        }
    }
    Ok(groups)
}

/// The `ViewType` a stored view carries (`UserView.ViewType`), bound from the
/// `Data` JSON as Jellyfin binds it ([`CollectionType::from_item_data`], the
/// reading the DTO projection shares), by its C# `ToString()` name: the
/// lowercase member name, or the number for a value no member names.
///
/// [`CollectionType::from_item_data`]: ferrofin_model::data::CollectionType::from_item_data
pub(crate) fn view_type_of(data: Option<&str>) -> Option<String> {
    ferrofin_model::data::CollectionType::from_item_data(data, "ViewType")
        .map(|kind| kind.json_name().into_owned())
}

/// `Path.GetFileName(path.TrimEnd(DirectorySeparatorChar))` after either
/// separator (see the module docs).
fn last_folder(path: &str) -> Option<&str> {
    let trimmed = path.trim_end_matches(['/', '\\']);
    trimmed
        .rsplit(['/', '\\'])
        .next()
        .filter(|segment| !segment.is_empty())
}

/// The row's `Id` as a [`Uuid`] (`None` for a malformed stored id, which can
/// then never equal the canonical one).
fn stored_id(view: &BaseItemEntity) -> Option<Uuid> {
    Uuid::parse_str(&view.id).ok()
}

/// Builds a `?, ?, …` placeholder list of length `n` (at least one).
fn placeholders(n: usize) -> String {
    if n == 0 {
        return "NULL".to_owned();
    }
    let mut s = String::with_capacity(n * 3);
    for i in 0..n {
        if i > 0 {
            s.push_str(", ");
        }
        s.push('?');
    }
    s
}

/// `ConsolidateAsync`: promotes a source view onto the canonical id when no
/// candidate carries it, reparents every child, moves the ancestor rows and
/// the user settings, and — last, because `BaseItems` cascades on `ParentId`
/// — deletes the stale views. Returns the number of stale views dropped.
async fn consolidate(
    tx: &mut dyn DbExec,
    view_type: &str,
    path: &Path,
    canonical: Uuid,
    candidates: &[BaseItemEntity],
    stale: &[&BaseItemEntity],
) -> Result<u64, ServiceError> {
    let stale_ids: Vec<String> = stale.iter().map(|view| view.id.clone()).collect();
    let canonical_db = guid_to_db(canonical);
    let mut source_id: Option<String> = None;

    if !candidates
        .iter()
        .any(|view| stored_id(view) == Some(canonical))
    {
        // Whichever of the old views the items ended up under is the one worth
        // keeping, so give the canonical id a copy of it.
        let source = pick_source(tx, stale, &stale_ids).await?;
        source_id = Some(source.id.clone());
        create_canonical_copy(tx, source, &canonical_db, path).await?;
    }

    let marks = placeholders(stale_ids.len());
    let reparent_sql =
        format!(r#"UPDATE "BaseItems" SET "ParentId" = ? WHERE "ParentId" IN ({marks})"#);
    let mut reparent = Sql::new(reparent_sql);
    reparent.bind(DbValue::Text(canonical_db.clone()));
    for id in &stale_ids {
        reparent.bind(DbValue::Text(id.clone()));
    }
    let reparented = tx
        .execute(&reparent)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;

    let retop_sql =
        format!(r#"UPDATE "BaseItems" SET "TopParentId" = ? WHERE "TopParentId" IN ({marks})"#);
    let mut retop = Sql::new(retop_sql);
    retop.bind(DbValue::Text(canonical_db.clone()));
    for id in &stale_ids {
        retop.bind(DbValue::Text(id.clone()));
    }
    tx.execute(&retop)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;

    move_ancestors(tx, &canonical_db, &stale_ids).await?;
    move_user_settings(tx, canonical, source_id.as_deref(), &stale_ids).await?;
    move_remaining_references(tx, &canonical_db, &stale_ids).await?;

    for id in &stale_ids {
        crate::item_persistence_service::move_user_data(&mut *tx, id, &canonical_db).await?;
    }
    // Nothing points at them any more, and BaseItems cascades on ParentId, so
    // this has to come last.
    let delete_sql = format!(r#"DELETE FROM "BaseItems" WHERE "Id" IN ({marks})"#);
    let mut delete = Sql::new(delete_sql);
    for id in &stale_ids {
        delete.bind(DbValue::Text(id.clone()));
    }
    tx.execute(&delete)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;

    tracing::info!(
        reparented,
        stale = stale_ids.len(),
        view_type,
        canonical_id = %canonical,
        "moved items and dropped stale views in favour of the canonical view"
    );
    Ok(stale_ids.len() as u64)
}

/// 12.1's `MoveRemainingReferencesAsync`: items owned by a stale view are
/// re-owned by the canonical one, and `LinkedChildren` rows naming a stale
/// view on either side are dropped — keyed by `(ParentId, SortOrder)`, they
/// cannot be re-pointed without risking a collision, and a view listing
/// linked children is meaningless anyway.
async fn move_remaining_references(
    tx: &mut dyn DbExec,
    canonical_db: &str,
    stale_ids: &[String],
) -> Result<(), ServiceError> {
    let marks = placeholders(stale_ids.len());
    let reown_sql = format!(r#"UPDATE "BaseItems" SET "OwnerId" = ? WHERE "OwnerId" IN ({marks})"#);
    let mut reown = Sql::new(reown_sql);
    reown.bind(DbValue::Text(canonical_db.to_owned()));
    for id in stale_ids {
        reown.bind(DbValue::Text(id.clone()));
    }
    tx.execute(&reown)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    let unlink_sql = format!(
        r#"DELETE FROM "LinkedChildren" WHERE "ParentId" IN ({marks}) OR "ChildId" IN ({marks})"#
    );
    let mut unlink = Sql::new(unlink_sql);
    for id in stale_ids.iter().chain(stale_ids) {
        unlink.bind(DbValue::Text(id.clone()));
    }
    tx.execute(&unlink)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    Ok(())
}

/// `PickSourceAsync`: the stale view with the most **direct** children
/// (`BaseItems.ParentId`), ties broken by the oldest `DateCreated`. Both
/// orderings are stable, so full ties keep the query order.
async fn pick_source<'a>(
    tx: &mut dyn DbExec,
    stale: &[&'a BaseItemEntity],
    stale_ids: &[String],
) -> Result<&'a BaseItemEntity, ServiceError> {
    let count_sql = format!(
        r#"SELECT "ParentId", COUNT(*) FROM "BaseItems"
           WHERE "ParentId" IN ({}) GROUP BY "ParentId""#,
        placeholders(stale_ids.len())
    );
    let mut count = Sql::new(count_sql);
    for id in stale_ids {
        count.bind(DbValue::Text(id.clone()));
    }
    let count_rows = tx
        .fetch_all(&count)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    // Read positionally: SQLite names the aggregate `COUNT(*)`, PostgreSQL
    // `count`.
    let child_counts: HashMap<String, i64> = count_rows
        .iter()
        .filter_map(|row| {
            row.text("ParentId").map(|parent| {
                (
                    parent.to_owned(),
                    match row.at(1) {
                        Some(DbValue::Integer(count)) => *count,
                        _ => 0,
                    },
                )
            })
        })
        .collect();
    let mut ordered: Vec<&'a BaseItemEntity> = stale.to_vec();
    ordered.sort_by_key(|view| {
        (
            std::cmp::Reverse(child_counts.get(&view.id).copied().unwrap_or(0)),
            view.date_created,
        )
    });
    ordered
        .first()
        .copied()
        .ok_or_else(|| ServiceError::backend("no stale view to promote"))
}

/// The C# `_libraryManager.CreateItem(new UserView { Path, Id, DateCreated,
/// DateModified, Name, ViewType, ForcedSortName })`: a fresh row carrying only
/// what the routine copies, plus the columns the save path would derive —
/// `SortName`, `PresentationUniqueKey` (the id in `N` form, the default for
/// an item with no override) and the folder flags. `ViewType` travels in the
/// `Data` blob, so the source's blob is what carries it. `TopParentId` is
/// copied too: for the Live TV view it is the view itself, and the caller's
/// stale → canonical rewrite then lands it on the new id, which is what
/// `GetTopParent()` computes for a fresh one.
/// Binds an optional text value, carrying PostgreSQL's type for the NULL
/// case (PostgreSQL fixes a parameter's type at parse time).
fn bind_opt_text(sql: &mut Sql, value: Option<&str>) {
    match value {
        Some(text) => {
            sql.bind(DbValue::Text(text.to_owned()));
        }
        None => {
            sql.bind_typed(DbValue::Null, "text");
        }
    }
}

async fn create_canonical_copy(
    tx: &mut dyn DbExec,
    source: &BaseItemEntity,
    canonical_db: &str,
    path: &Path,
) -> Result<(), ServiceError> {
    let sort_name = source.sort_name.clone().or_else(|| {
        source
            .forced_sort_name
            .as_deref()
            .map(ferrofin_util::sort_name::forced_sort_key)
            .or_else(|| {
                source
                    .name
                    .as_deref()
                    .map(ferrofin_util::sort_name::create_sort_name)
            })
    });
    let presentation_key = Uuid::parse_str(canonical_db)
        .map(|id| id.as_simple().to_string())
        .map_err(|e| ServiceError::backend(format!("canonical view id: {e}")))?;
    let mut insert = Sql::new(concat!(
        r#"INSERT INTO "BaseItems"
           ("Id", "Type", "Name", "SortName", "ForcedSortName", "Path",
            "DateCreated", "DateModified", "Data", "TopParentId",
            "PresentationUniqueKey", "IsFolder", "IsInMixedFolder", "IsLocked",
            "IsMovie", "IsRepeat", "IsSeries", "IsVirtualItem", "UnratedType", "#,
        crate::item_persistence_service::unset_columns!(),
        r#")
           VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 1, 0, 0, 0, 0, 0, 0, ?12, "#,
        crate::item_persistence_service::unset_values!(),
        ")"
    ));
    insert.bind(DbValue::Text(canonical_db.to_owned()));
    insert.bind(DbValue::Text(source.type_.clone()));
    bind_opt_text(&mut insert, source.name.as_deref());
    bind_opt_text(&mut insert, sort_name.as_deref());
    bind_opt_text(&mut insert, source.forced_sort_name.as_deref());
    insert.bind(DbValue::Text(path.to_string_lossy().into_owned()));
    bind_opt_text(
        &mut insert,
        opt_datetime_to_db(source.date_created).as_deref(),
    );
    bind_opt_text(
        &mut insert,
        opt_datetime_to_db(source.date_modified).as_deref(),
    );
    bind_opt_text(&mut insert, source.data.as_deref());
    bind_opt_text(&mut insert, source.top_parent_id.as_deref());
    insert.bind(DbValue::Text(presentation_key));
    insert.bind(DbValue::Text(
        crate::item_persistence_service::unrated_type_name(
            crate::item_type_lookup::kind_from_type_name(&source.type_)
                .unwrap_or(BaseItemKind::Folder),
        ),
    ));
    tx.execute(&insert)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    Ok(())
}

/// `MoveAncestorsAsync`: every item recorded under a stale view is recorded
/// under the canonical one instead. The pair is the primary key, so anything
/// already recorded against the canonical view stays put.
async fn move_ancestors(
    tx: &mut dyn DbExec,
    canonical_db: &str,
    stale_ids: &[String],
) -> Result<(), ServiceError> {
    let marks = placeholders(stale_ids.len());
    let select_sql =
        format!(r#"SELECT DISTINCT "ItemId" FROM "AncestorIds" WHERE "ParentItemId" IN ({marks})"#);
    let mut select = Sql::new(select_sql);
    for id in stale_ids {
        select.bind(DbValue::Text(id.clone()));
    }
    let item_rows = tx
        .fetch_all(&select)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    let items: Vec<String> = item_rows
        .iter()
        .filter_map(|row| row.text("ItemId"))
        .map(str::to_owned)
        .collect();

    let delete_sql = format!(r#"DELETE FROM "AncestorIds" WHERE "ParentItemId" IN ({marks})"#);
    let mut delete = Sql::new(delete_sql);
    for id in stale_ids {
        delete.bind(DbValue::Text(id.clone()));
    }
    tx.execute(&delete)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;

    if items.is_empty() {
        return Ok(());
    }
    let mut existing_sql =
        Sql::new(r#"SELECT "ItemId" FROM "AncestorIds" WHERE "ParentItemId" = ?1"#);
    existing_sql.bind(DbValue::Text(canonical_db.to_owned()));
    let existing_rows = tx
        .fetch_all(&existing_sql)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    let existing: HashSet<Uuid> = existing_rows
        .iter()
        .filter_map(|row| row.text("ItemId"))
        .filter_map(|id| Uuid::parse_str(id).ok())
        .collect();
    for item in items {
        if Uuid::parse_str(&item).is_ok_and(|id| existing.contains(&id)) {
            continue;
        }
        let mut insert = Sql::new(insert_or_ignore(
            r#"INTO "AncestorIds" ("ItemId", "ParentItemId") VALUES (?1, ?2)"#,
            tx.dialect(),
        ));
        insert.bind(DbValue::Text(item));
        insert.bind(DbValue::Text(canonical_db.to_owned()));
        tx.execute(&insert)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
    }
    Ok(())
}

/// The three tables keyed by a view's id that hold per-user display settings.
const DISPLAY_SETTING_TABLES: [&str; 3] = [
    "DisplayPreferences",
    "ItemDisplayPreferences",
    "CustomItemDisplayPreferences",
];

/// `MoveUserSettingsAsync`: a view holding no children still holds the
/// ordering it was given and whether it was hidden. Only the promoted source
/// can hand its display-preference rows over — the rest would collide on the
/// one row per user, item and client — so every other stale view's rows are
/// dropped. Then every `OrderedViews` / `MyMediaExcludes` preference has its
/// stale ids rewritten to the canonical one ([`rewrite_view_preference`]).
async fn move_user_settings(
    tx: &mut dyn DbExec,
    canonical: Uuid,
    source_id: Option<&str>,
    stale_ids: &[String],
) -> Result<(), ServiceError> {
    let canonical_db = guid_to_db(canonical);
    let dropped: Vec<&String> = stale_ids
        .iter()
        .filter(|id| Some(id.as_str()) != source_id)
        .collect();

    if let Some(moved) = source_id {
        for table in DISPLAY_SETTING_TABLES {
            let mut update = Sql::new(format!(
                r#"UPDATE "{table}" SET "ItemId" = ?1 WHERE "ItemId" = ?2"#
            ));
            update.bind(DbValue::Text(canonical_db.clone()));
            update.bind(DbValue::Text(moved.to_owned()));
            tx.execute(&update)
                .await
                .map_err(|e| ServiceError::Backend(e.to_string()))?;
        }
    }

    if !dropped.is_empty() {
        let marks = placeholders(dropped.len());
        for table in DISPLAY_SETTING_TABLES {
            let delete_sql = format!(r#"DELETE FROM "{table}" WHERE "ItemId" IN ({marks})"#);
            let mut delete = Sql::new(delete_sql);
            for id in &dropped {
                delete.bind(DbValue::Text((*id).clone()));
            }
            tx.execute(&delete)
                .await
                .map_err(|e| ServiceError::Backend(e.to_string()))?;
        }
    }

    let stale: Vec<Uuid> = stale_ids
        .iter()
        .filter_map(|id| Uuid::parse_str(id).ok())
        .collect();
    let mut select =
        Sql::new(r#"SELECT "Id", "Value" FROM "Preferences" WHERE "Kind" IN (?1, ?2)"#);
    select.bind(DbValue::Integer(i64::from(i32::from(
        PreferenceKind::OrderedViews,
    ))));
    select.bind(DbValue::Integer(i64::from(i32::from(
        PreferenceKind::MyMediaExcludes,
    ))));
    let preference_rows = tx
        .fetch_all(&select)
        .await
        .map_err(|e| ServiceError::Backend(e.to_string()))?;
    let preferences: Vec<(i64, String)> = preference_rows
        .iter()
        .filter_map(|row| {
            row.integer("Id")
                .zip(row.text("Value"))
                .map(|(id, value)| (id, value.to_owned()))
        })
        .collect();
    for (id, value) in preferences {
        let Some(rewritten) = rewrite_view_preference(&value, &stale, canonical) else {
            continue;
        };
        // `RowVersion` is the entity's concurrency token, bumped on every
        // save the way `OnSavingChanges` does it.
        let mut update = Sql::new(
            r#"UPDATE "Preferences" SET "Value" = ?2, "RowVersion" = "RowVersion" + 1
               WHERE "Id" = ?1"#,
        );
        update.bind(DbValue::Integer(id));
        update.bind(DbValue::Text(rewritten));
        tx.execute(&update)
            .await
            .map_err(|e| ServiceError::Backend(e.to_string()))?;
    }
    Ok(())
}

/// Rewrites one `OrderedViews` / `MyMediaExcludes` value: split on `,`,
/// trimmed, empties dropped; each token that parses as a `Guid` and names a
/// stale view becomes the canonical id, de-duplicated **after** substitution
/// (the same view can be listed twice once both of its ids point at the same
/// place); a rewritten token keeps its input's form — dashed (`D`) if it had
/// dashes, else plain (`N`) — while untouched tokens are re-emitted as they
/// were, unparseable ones included. `None` when nothing was stale, so the row
/// is left alone exactly as the C# `if (!touched) continue;` leaves it.
#[must_use]
pub fn rewrite_view_preference(value: &str, stale: &[Uuid], canonical: Uuid) -> Option<String> {
    let mut rewritten: Vec<String> = Vec::new();
    let mut seen: HashSet<Uuid> = HashSet::new();
    let mut touched = false;
    for raw in value.split(',') {
        let token = raw.trim();
        if token.is_empty() {
            continue;
        }
        // Clients write these in both the dashed and the plain form, so
        // compare them parsed.
        let Some(mut parsed) = ferrofin_util::guid_extensions::parse_dotnet_guid(token) else {
            rewritten.push(token.to_owned());
            continue;
        };
        let is_stale = stale.contains(&parsed);
        if is_stale {
            parsed = canonical;
            touched = true;
        }
        if !seen.insert(parsed) {
            continue;
        }
        rewritten.push(if is_stale {
            if token.contains('-') {
                parsed.as_hyphenated().to_string()
            } else {
                parsed.as_simple().to_string()
            }
        } else {
            token.to_owned()
        });
    }
    touched.then(|| rewritten.join(","))
}

/// Seeds the adopted token path and historical refresh and save dates for the
/// warm-view test: Jellyfin refreshes the view once it creates it.
#[cfg(test)]
pub(crate) async fn seed_adopted_folder_view(db: &Database, id: Uuid) -> Result<(), sqlx::Error> {
    let mut connection = db.acquire_writer().await.map_err(sqlx::Error::from)?;
    let mut update = Sql::new(
        r#"UPDATE "BaseItems" SET "Path" = '%MetadataPath%\views\folders', "IsFolder" = 1, "DateLastRefreshed" = '2024-01-01 00:00:00', "DateLastSaved" = '2024-01-01 00:00:00' WHERE "Id" = ?1"#,
    );
    update.bind(DbValue::Text(guid_to_db(id)));
    connection
        .execute(&update)
        .await
        .map_err(sqlx::Error::from)?;
    Ok(())
}

/// Seeds an explicit stored sort key for named-view comparer regressions.
#[cfg(test)]
pub(crate) async fn seed_view_sort_name(
    db: &Database,
    id: Uuid,
    name: &str,
) -> Result<(), sqlx::Error> {
    let mut connection = db.acquire_writer().await.map_err(sqlx::Error::from)?;
    let mut update = Sql::new(r#"UPDATE "BaseItems" SET "SortName" = ?2 WHERE "Id" = ?1"#);
    update.bind(DbValue::Text(guid_to_db(id)));
    update.bind(DbValue::Text(name.to_owned()));
    connection
        .execute(&update)
        .await
        .map_err(sqlx::Error::from)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{fetch_item_opt, seed_named_user, test_db};
    use chrono::{DateTime, TimeZone, Utc};
    use ferrofin_db::store::datetime_to_db;
    use rstest::rstest;

    const DATA_DIR: &str = "/config";
    const METADATA: &str = "/config/metadata";

    fn mode() -> IdDerivation {
        IdDerivation::Jellyfin {
            program_data_path: Some(DATA_DIR.to_owned()),
        }
    }

    fn metadata_path() -> PathBuf {
        PathBuf::from(METADATA)
    }

    /// The 10.11 id of a type-wide view: the localized name in the key.
    fn legacy_named_view_id(view_path: &str, name: &str) -> Uuid {
        item_type_lookup::derive_item_id_with(
            &mode(),
            BaseItemKind::UserView,
            &format!("{view_path}_namedview_{name}"),
        )
        .expect("user view id")
    }

    fn at(year: i32, month: u32, day: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(year, month, day, 12, 0, 0).unwrap()
    }

    /// A `UserView` row the way 10.11.8 / Ferrofin store one.
    struct ViewRow<'a> {
        id: Uuid,
        name: &'a str,
        path: &'a str,
        view_type: &'a str,
        created: DateTime<Utc>,
    }

    async fn seed_view(db: &Database, row: &ViewRow<'_>) {
        sqlx::query(
            r#"INSERT INTO "BaseItems"
               ("Id", "Type", "Name", "SortName", "ForcedSortName", "Path", "DateCreated",
                "DateModified", "Data", "TopParentId", "IsFolder", "IsInMixedFolder",
                "IsLocked", "IsMovie", "IsRepeat", "IsSeries", "IsVirtualItem")
               VALUES (?1, ?2, ?3, lower(?3), ?3, ?4, ?5, ?5, ?6, ?1, 1, 0, 0, 0, 0, 0, 0)"#,
        )
        .bind(guid_to_db(row.id))
        .bind(stored_type_name(BaseItemKind::UserView).unwrap())
        .bind(row.name)
        .bind(row.path)
        .bind(datetime_to_db(row.created))
        .bind(format!(r#"{{"ViewType":"{}"}}"#, row.view_type))
        .execute(db.writer())
        .await
        .expect("insert view");
    }

    async fn seed_child(db: &Database, id: Uuid, kind: BaseItemKind, parent: Uuid) {
        sqlx::query(
            r#"INSERT INTO "BaseItems"
               ("Id", "Type", "Name", "ParentId", "TopParentId", "IsFolder", "IsInMixedFolder",
                "IsLocked", "IsMovie", "IsRepeat", "IsSeries", "IsVirtualItem")
               VALUES (?1, ?2, ?3, ?4, ?4, 0, 0, 0, 0, 0, 0, 0)"#,
        )
        .bind(guid_to_db(id))
        .bind(stored_type_name(kind).unwrap())
        .bind(format!("child {id}"))
        .bind(guid_to_db(parent))
        .execute(db.writer())
        .await
        .expect("insert child");
        sqlx::query(r#"INSERT INTO "AncestorIds" ("ItemId", "ParentItemId") VALUES (?1, ?2)"#)
            .bind(guid_to_db(id))
            .bind(guid_to_db(parent))
            .execute(db.writer())
            .await
            .expect("insert ancestor");
    }

    async fn seed_display_settings(db: &Database, user: Uuid, view: Uuid, client: &str) {
        sqlx::query(
            r#"INSERT INTO "DisplayPreferences" ("ChromecastVersion", "Client",
                "EnableNextVideoInfoOverlay", "ItemId", "ScrollDirection", "ShowBackdrop",
                "ShowSidebar", "SkipBackwardLength", "SkipForwardLength", "UserId")
                VALUES (0, ?1, 1, ?2, 0, 0, 1, 10000, 30000, ?3)"#,
        )
        .bind(client)
        .bind(guid_to_db(view))
        .bind(guid_to_db(user))
        .execute(db.writer())
        .await
        .expect("insert display preferences");
        sqlx::query(
            r#"INSERT INTO "ItemDisplayPreferences" ("Client", "ItemId", "RememberIndexing",
                "RememberSorting", "SortBy", "SortOrder", "UserId", "ViewType")
                VALUES (?1, ?2, 0, 1, 'SortName', 0, ?3, 4)"#,
        )
        .bind(client)
        .bind(guid_to_db(view))
        .bind(guid_to_db(user))
        .execute(db.writer())
        .await
        .expect("insert item display preferences");
        sqlx::query(
            r#"INSERT INTO "CustomItemDisplayPreferences" ("Client", "ItemId", "Key",
                "UserId", "Value") VALUES (?1, ?2, 'landing', ?3, 'guide')"#,
        )
        .bind(client)
        .bind(guid_to_db(view))
        .bind(guid_to_db(user))
        .execute(db.writer())
        .await
        .expect("insert custom display preferences");
    }

    async fn seed_preference(db: &Database, user: Uuid, kind: PreferenceKind, value: &str) {
        sqlx::query(
            r#"INSERT INTO "Preferences" ("Kind", "RowVersion", "UserId", "Value")
               VALUES (?1, 1, ?2, ?3)"#,
        )
        .bind(i32::from(kind))
        .bind(guid_to_db(user))
        .bind(value)
        .execute(db.writer())
        .await
        .expect("insert preference");
    }

    async fn preference(db: &Database, user: Uuid, kind: PreferenceKind) -> String {
        sqlx::query_scalar(
            r#"SELECT "Value" FROM "Preferences" WHERE "UserId" = ?1 AND "Kind" = ?2"#,
        )
        .bind(guid_to_db(user))
        .bind(i32::from(kind))
        .fetch_one(db.pool())
        .await
        .expect("preference")
    }

    async fn display_setting_item_ids(db: &Database, table: &str) -> Vec<String> {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            r#"SELECT "ItemId" FROM "{table}" ORDER BY "ItemId""#
        )))
        .fetch_all(db.pool())
        .await
        .expect("display setting rows")
    }

    async fn ancestor_pairs(db: &Database) -> Vec<(String, String)> {
        sqlx::query_as(
            r#"SELECT "ItemId", "ParentItemId" FROM "AncestorIds" ORDER BY "ItemId", "ParentItemId""#,
        )
        .fetch_all(db.pool())
        .await
        .expect("ancestor rows")
    }

    /// The Live TV view is the one that hurts: every channel and program is
    /// parented to it, so a localized name used to leave them behind under a
    /// view nothing looks up any more.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn a_localized_live_tv_view_is_promoted_onto_the_canonical_id() {
        let db = test_db().await;
        let user = Uuid::from_u128(0x71);
        seed_named_user(&db, user, "viewer").await;
        let view_path = "/config/metadata/views/livetv";
        let stale_id = legacy_named_view_id(view_path, "TV en direct");
        let canonical = named_view_id(&mode(), &metadata_path(), "livetv").expect("id");
        assert_ne!(stale_id, canonical);
        seed_view(
            &db,
            &ViewRow {
                id: stale_id,
                name: "TV en direct",
                path: view_path,
                view_type: "livetv",
                created: at(2024, 3, 1),
            },
        )
        .await;
        let channel_a = Uuid::from_u128(0xA1);
        let channel_b = Uuid::from_u128(0xA2);
        let program = Uuid::from_u128(0xA3);
        seed_child(&db, channel_a, BaseItemKind::LiveTvChannel, stale_id).await;
        seed_child(&db, channel_b, BaseItemKind::LiveTvChannel, stale_id).await;
        seed_child(&db, program, BaseItemKind::LiveTvProgram, stale_id).await;
        seed_display_settings(&db, user, stale_id, "emby").await;
        crate::test_support::seed_user_data(&db, user, stale_id, true, None).await;
        let movies = Uuid::from_u128(0x1111);
        let music = Uuid::from_u128(0x2222);
        seed_preference(
            &db,
            user,
            PreferenceKind::OrderedViews,
            &format!(
                "{}, {} ,{}",
                movies.as_hyphenated(),
                stale_id.as_hyphenated(),
                music.as_simple()
            ),
        )
        .await;
        seed_preference(
            &db,
            user,
            PreferenceKind::MyMediaExcludes,
            &stale_id.as_simple().to_string(),
        )
        .await;

        let dropped = consolidate_localized_user_views(&db, &mode(), &metadata_path())
            .await
            .expect("consolidate");
        assert_eq!(dropped, 1);

        let (history_item, history_key): (String, String) = sqlx::query_as(
            r#"SELECT "ItemId", "CustomDataKey" FROM "UserData" WHERE "UserId" = ?1"#,
        )
        .bind(guid_to_db(user))
        .fetch_one(db.pool())
        .await
        .unwrap();
        assert_eq!(
            (history_item, history_key),
            (guid_to_db(canonical), canonical.to_string())
        );

        // The canonical view is a copy of the promoted source.
        let view = fetch_item_opt(&db, canonical)
            .await
            .expect("canonical view");
        assert_eq!(view.name.as_deref(), Some("TV en direct"));
        assert_eq!(view.forced_sort_name.as_deref(), Some("TV en direct"));
        // the id from the resolved path, the row as upstream stores it (gl-1581)
        assert_eq!(view.path.as_deref(), Some("%MetadataPath%/views/livetv"));
        assert_eq!(view.date_created, Some(at(2024, 3, 1)));
        assert_eq!(view.data.as_deref(), Some(r#"{"ViewType":"livetv"}"#));
        assert_eq!(
            view.top_parent_id.as_deref(),
            Some(guid_to_db(canonical).as_str())
        );
        // Upstream's values where the view has none (gl-1580).
        assert_eq!(
            crate::item_persistence_service::null_mapper_columns(&db, canonical).await,
            Vec::<&str>::new()
        );
        assert!(
            fetch_item_opt(&db, stale_id).await.is_none(),
            "stale view gone"
        );

        for child in [channel_a, channel_b, program] {
            let row = fetch_item_opt(&db, child).await.expect("child");
            assert_eq!(
                row.parent_id.as_deref(),
                Some(guid_to_db(canonical).as_str())
            );
            assert_eq!(
                row.top_parent_id.as_deref(),
                Some(guid_to_db(canonical).as_str())
            );
        }
        let mut expected: Vec<(String, String)> = [channel_a, channel_b, program]
            .iter()
            .map(|id| (guid_to_db(*id), guid_to_db(canonical)))
            .collect();
        expected.sort();
        assert_eq!(ancestor_pairs(&db).await, expected);

        for table in DISPLAY_SETTING_TABLES {
            assert_eq!(
                display_setting_item_ids(&db, table).await,
                vec![guid_to_db(canonical)],
                "{table} moved to the canonical id"
            );
        }
        assert_eq!(
            preference(&db, user, PreferenceKind::OrderedViews).await,
            format!(
                "{},{},{}",
                movies.as_hyphenated(),
                canonical.as_hyphenated(),
                music.as_simple()
            ),
            "the dashed token stays dashed, the rest are re-emitted as they were"
        );
        assert_eq!(
            preference(&db, user, PreferenceKind::MyMediaExcludes).await,
            canonical.as_simple().to_string(),
            "the plain token stays plain"
        );
        assert_eq!(
            db.meta_get(USER_VIEWS_CONSOLIDATED_META_KEY)
                .await
                .expect("meta")
                .as_deref(),
            Some("1")
        );

        // A second boot is a no-op.
        let again = consolidate_localized_user_views(&db, &mode(), &metadata_path())
            .await
            .expect("second run");
        assert_eq!(again, 0);
        assert_eq!(ancestor_pairs(&db).await, expected);
        assert_eq!(
            preference(&db, user, PreferenceKind::OrderedViews).await,
            format!(
                "{},{},{}",
                movies.as_hyphenated(),
                canonical.as_hyphenated(),
                music.as_simple()
            )
        );
    }

    /// The owner's real 12.0 database: the canonical `Playlists` view exists
    /// beside two stale ones. Nothing is promoted; both duplicates fold into
    /// the canonical view and their display settings are dropped.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn stale_duplicates_beside_the_canonical_view_are_folded_without_promotion() {
        let db = test_db().await;
        let user = Uuid::from_u128(0x72);
        seed_named_user(&db, user, "viewer").await;
        let canonical = named_view_id(&mode(), &metadata_path(), "playlists").expect("id");
        seed_view(
            &db,
            &ViewRow {
                id: canonical,
                name: "Playlists",
                path: "/config/metadata/views/playlists",
                view_type: "playlists",
                created: at(2026, 9, 1),
            },
        )
        .await;
        // The 10.11 view: folder and key both spelled after the localized name.
        let stale_named = legacy_named_view_id("/config/metadata/views/Playlists", "Playlists");
        seed_view(
            &db,
            &ViewRow {
                id: stale_named,
                name: "Playlists",
                path: "/config/metadata/views/Playlists",
                view_type: "playlists",
                created: at(2025, 1, 1),
            },
        )
        .await;
        // A view adopted from a Windows Jellyfin, trailing separator and all.
        let stale_windows = Uuid::from_u128(0xB2);
        seed_view(
            &db,
            &ViewRow {
                id: stale_windows,
                name: "Wiedergabelisten",
                path: r"C:\ProgramData\Jellyfin\metadata\views\playlists\",
                view_type: "playlists",
                created: at(2025, 6, 1),
            },
        )
        .await;
        // A per-user playlists view lives in a folder named after its id and
        // is never a candidate.
        let per_user = Uuid::from_u128(0xB3);
        seed_view(
            &db,
            &ViewRow {
                id: per_user,
                name: "Playlists",
                path: "/config/metadata/views/000000000000000000000000000000b3",
                view_type: "playlists",
                created: at(2025, 6, 1),
            },
        )
        .await;
        let playlist = Uuid::from_u128(0xC1);
        seed_child(&db, playlist, BaseItemKind::Playlist, stale_named).await;
        seed_display_settings(&db, user, canonical, "web").await;
        seed_display_settings(&db, user, stale_named, "tv").await;
        seed_display_settings(&db, user, stale_windows, "mobile").await;
        seed_preference(
            &db,
            user,
            PreferenceKind::OrderedViews,
            &format!(
                "{},{},{},{}",
                canonical.as_hyphenated(),
                stale_named.as_hyphenated(),
                stale_windows.as_simple(),
                per_user.as_hyphenated()
            ),
        )
        .await;
        seed_preference(&db, user, PreferenceKind::MyMediaExcludes, "").await;

        let dropped = consolidate_localized_user_views(&db, &mode(), &metadata_path())
            .await
            .expect("consolidate");
        assert_eq!(dropped, 2);

        let view = fetch_item_opt(&db, canonical)
            .await
            .expect("canonical view");
        assert_eq!(view.name.as_deref(), Some("Playlists"));
        assert_eq!(view.date_created, Some(at(2026, 9, 1)), "not overwritten");
        assert!(fetch_item_opt(&db, stale_named).await.is_none());
        assert!(fetch_item_opt(&db, stale_windows).await.is_none());
        assert!(
            fetch_item_opt(&db, per_user).await.is_some(),
            "not a candidate"
        );
        let row = fetch_item_opt(&db, playlist).await.expect("playlist");
        assert_eq!(
            row.parent_id.as_deref(),
            Some(guid_to_db(canonical).as_str())
        );
        assert_eq!(
            ancestor_pairs(&db).await,
            vec![(guid_to_db(playlist), guid_to_db(canonical))]
        );
        for table in DISPLAY_SETTING_TABLES {
            assert_eq!(
                display_setting_item_ids(&db, table).await,
                vec![guid_to_db(canonical)],
                "{table}: the canonical view's own row stays, the stale views' rows are dropped"
            );
        }
        assert_eq!(
            preference(&db, user, PreferenceKind::OrderedViews).await,
            format!("{},{}", canonical.as_hyphenated(), per_user.as_hyphenated()),
            "both stale ids fold into the canonical token already listed"
        );
        assert_eq!(
            preference(&db, user, PreferenceKind::MyMediaExcludes).await,
            ""
        );
    }

    /// A view without a `ViewType`, or one whose folder is not the type's, is
    /// outside the routine's remit, and a database with nothing to do still
    /// records the marker.
    #[tokio::test]
    async fn views_outside_the_remit_are_left_alone() {
        let db = test_db().await;
        let untyped = Uuid::from_u128(0xD1);
        sqlx::query(
            r#"INSERT INTO "BaseItems" ("Id", "Type", "Name", "Path", "IsFolder",
               "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat", "IsSeries", "IsVirtualItem")
               VALUES (?1, ?2, 'Folders', '/config/metadata/views/folders', 1, 0, 0, 0, 0, 0, 0)"#,
        )
        .bind(guid_to_db(untyped))
        .bind(stored_type_name(BaseItemKind::UserView).unwrap())
        .execute(db.writer())
        .await
        .expect("insert untyped view");
        let elsewhere = Uuid::from_u128(0xD2);
        seed_view(
            &db,
            &ViewRow {
                id: elsewhere,
                name: "Movies",
                path: "/config/metadata/views/38_namedview_movies",
                view_type: "movies",
                created: at(2025, 1, 1),
            },
        )
        .await;

        let dropped = consolidate_localized_user_views(&db, &mode(), &metadata_path())
            .await
            .expect("consolidate");
        assert_eq!(dropped, 0);
        assert!(fetch_item_opt(&db, untyped).await.is_some());
        assert!(fetch_item_opt(&db, elsewhere).await.is_some());
        assert_eq!(
            db.meta_get(USER_VIEWS_CONSOLIDATED_META_KEY)
                .await
                .expect("meta")
                .as_deref(),
            Some("1")
        );
    }

    /// `PickSourceAsync`: most direct children wins, ties go to the oldest.
    #[tokio::test]
    async fn the_source_is_the_stale_view_with_the_most_children_then_the_oldest() {
        let db = test_db().await;
        let path = "/config/metadata/views/livetv";
        let older_empty = legacy_named_view_id(path, "Live TV");
        let newer_full = legacy_named_view_id(path, "TV en direct");
        let oldest_empty = legacy_named_view_id(path, "ライブTV");
        for (id, name, created) in [
            (older_empty, "Live TV", at(2023, 1, 1)),
            (newer_full, "TV en direct", at(2025, 1, 1)),
            (oldest_empty, "ライブTV", at(2022, 1, 1)),
        ] {
            seed_view(
                &db,
                &ViewRow {
                    id,
                    name,
                    path,
                    view_type: "livetv",
                    created,
                },
            )
            .await;
        }
        seed_child(
            &db,
            Uuid::from_u128(0xE1),
            BaseItemKind::LiveTvChannel,
            newer_full,
        )
        .await;

        consolidate_localized_user_views(&db, &mode(), &metadata_path())
            .await
            .expect("consolidate");
        let canonical = named_view_id(&mode(), &metadata_path(), "livetv").expect("id");
        let view = fetch_item_opt(&db, canonical).await.expect("canonical");
        assert_eq!(
            view.name.as_deref(),
            Some("TV en direct"),
            "children beat age"
        );

        // And with no children anywhere, the oldest is the source.
        let db = test_db().await;
        for (id, name, created) in [
            (older_empty, "Live TV", at(2023, 1, 1)),
            (oldest_empty, "ライブTV", at(2022, 1, 1)),
        ] {
            seed_view(
                &db,
                &ViewRow {
                    id,
                    name,
                    path,
                    view_type: "livetv",
                    created,
                },
            )
            .await;
        }
        consolidate_localized_user_views(&db, &mode(), &metadata_path())
            .await
            .expect("consolidate");
        let view = fetch_item_opt(&db, canonical).await.expect("canonical");
        assert_eq!(view.name.as_deref(), Some("ライブTV"));
    }

    #[rstest]
    #[case::untouched_row_is_left_alone("aaaaaaaa-0000-0000-0000-000000000001,junk", None)]
    #[case::dashed_stays_dashed(
        "00000000-0000-0000-0000-00000000000a",
        Some("ffffffff-ffff-ffff-ffff-ffffffffffff")
    )]
    #[case::plain_stays_plain(
        "0000000000000000000000000000000a",
        Some("ffffffffffffffffffffffffffffffff")
    )]
    #[case::deduped_after_substitution(
        "0000000000000000000000000000000a,00000000-0000-0000-0000-00000000000b,ffffffff-ffff-ffff-ffff-ffffffffffff",
        Some("ffffffffffffffffffffffffffffffff")
    )]
    #[case::unparseable_and_untouched_tokens_kept_verbatim(
        " junk , 0000000000000000000000000000000A ,, AAAAAAAA-0000-0000-0000-000000000001 ",
        Some("junk,ffffffffffffffffffffffffffffffff,AAAAAAAA-0000-0000-0000-000000000001")
    )]
    #[case::parenthesized_is_a_guid(
        "(00000000-0000-0000-0000-00000000000a)",
        Some("ffffffff-ffff-ffff-ffff-ffffffffffff")
    )]
    #[case::urn_is_not_a_guid("urn:uuid:00000000-0000-0000-0000-00000000000a", None)]
    fn preference_values_are_rewritten_like_move_user_settings(
        #[case] value: &str,
        #[case] expected: Option<&str>,
    ) {
        let stale = [Uuid::from_u128(0xA), Uuid::from_u128(0xB)];
        let canonical = Uuid::from_u128(u128::MAX);
        assert_eq!(
            rewrite_view_preference(value, &stale, canonical).as_deref(),
            expected
        );
    }

    #[rstest]
    #[case("/config/metadata/views/livetv", Some("livetv"))]
    #[case("/config/metadata/views/livetv/", Some("livetv"))]
    #[case(r"C:\ProgramData\Jellyfin\metadata\views\livetv", Some("livetv"))]
    #[case(r"C:\ProgramData\Jellyfin\metadata\views\livetv\", Some("livetv"))]
    #[case("", None)]
    #[case("/", None)]
    fn last_folder_takes_the_segment_after_either_separator(
        #[case] path: &str,
        #[case] expected: Option<&str>,
    ) {
        assert_eq!(last_folder(path), expected);
    }

    #[rstest]
    #[case(Some(r#"{"ViewType":"livetv"}"#), Some("livetv"))]
    #[case(Some(r#"{"ViewType":"LiveTv"}"#), Some("livetv"))]
    #[case(Some(r#"{"ViewType":10}"#), Some("livetv"))]
    #[case(Some(r#"{"ViewType":110}"#), Some("movieresume"))]
    #[case(Some(r#"{"ViewType":99}"#), Some("99"))]
    #[case(Some(r#"{"ViewType":"nonsense"}"#), None)]
    #[case(Some(r#"{"ViewType":""}"#), None)]
    #[case(Some(r#"{"ViewType":null}"#), None)]
    #[case(Some(r#"{"DisplayParentId":"x"}"#), None)]
    #[case(Some("not json"), None)]
    #[case(None, None)]
    fn view_type_is_read_from_the_data_blob(
        #[case] data: Option<&str>,
        #[case] expected: Option<&str>,
    ) {
        assert_eq!(view_type_of(data).as_deref(), expected);
    }

    /// The canonical id strips the program-data path, so servers with
    /// different data directories agree on it, and it no longer depends on
    /// the localized name.
    #[test]
    fn named_view_id_is_data_dir_independent_and_name_free() {
        let mut ids = HashSet::new();
        for data_dir in ["/config", "/data", "/var/lib/ferrofin"] {
            let mode = IdDerivation::Jellyfin {
                program_data_path: Some(data_dir.to_owned()),
            };
            let metadata = Path::new(data_dir).join("metadata");
            ids.insert(named_view_id(&mode, &metadata, "livetv").expect("id"));
        }
        assert_eq!(ids.len(), 1);
        let canonical = ids.into_iter().next().unwrap();
        assert_ne!(
            canonical,
            legacy_named_view_id("/config/metadata/views/livetv", "Live TV")
        );
        assert_eq!(
            named_view_path(Path::new("/config/metadata"), "livetv"),
            PathBuf::from("/config/metadata/views/livetv")
        );
    }

    /// What one run of [`exercise_user_views`] observed.
    #[derive(Debug, PartialEq, Eq)]
    struct UserViewObservations {
        dropped: u64,
        second_run: u64,
        canonical_name: Option<String>,
        canonical_path: Option<String>,
        canonical_created: Option<DateTime<Utc>>,
        stale_named_exists: bool,
        stale_windows_exists: bool,
        per_user_exists: bool,
        playlist_parent: Option<String>,
        playlist_top_parent: Option<String>,
        playlist_owner: Option<String>,
        ancestors: Vec<(String, String)>,
        display_ids: Vec<Vec<String>>,
        ordered_views: String,
        my_media_excludes: String,
        user_data: Vec<(String, String)>,
        linked_children: Vec<(String, String)>,
        livetv_name: Option<String>,
        livetv_path: Option<String>,
        livetv_child_ids: Vec<String>,
        livetv_stale: Vec<bool>,
        meta: Option<String>,
    }

    /// Runs one statement through the neutral executor on `db`.
    async fn neutral_exec(db: &Database, sql: &Sql) {
        let mut connection = db.acquire_writer().await.expect("writer");
        connection.execute(sql).await.expect("execute");
    }

    /// Binds one statement's values in order and runs it.
    async fn neutral_run(db: &Database, mut sql: Sql, binds: Vec<DbValue>) {
        for bind in binds {
            sql.bind(bind);
        }
        neutral_exec(db, &sql).await;
    }

    fn text(value: &str) -> DbValue {
        DbValue::Text(value.to_owned())
    }

    /// Seeds a user through the neutral executor, so the same fixture runs
    /// on SQLite and PostgreSQL.
    async fn seed_user_neutral(db: &Database, id: Uuid, username: &str) {
        neutral_run(
            db,
            Sql::new(
                r#"INSERT INTO "Users"
                   ("Id", "AuthenticationProviderId", "DisplayCollectionsView",
                    "DisplayMissingEpisodes", "EnableAutoLogin", "EnableLocalPassword",
                    "EnableNextEpisodeAutoPlay", "EnableUserPreferenceAccess",
                    "HidePlayedInLatest", "InternalId", "InvalidLoginAttemptCount",
                    "MaxActiveSessions", "MustUpdatePassword",
                    "PasswordResetProviderId", "PlayDefaultAudioTrack",
                    "RememberAudioSelections", "RememberSubtitleSelections",
                    "RowVersion", "SubtitleMode", "SyncPlayAccess", "Username", "NormalizedUsername")
                   VALUES (?, '', 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, '', 1, 1, 1, 0, 0, 0, ?, ?)"#,
            ),
            vec![
                text(&guid_to_db(id)),
                text(username),
                text(&ferrofin_util::string_extensions::upper_invariant(username)),
            ],
        )
        .await;
    }

    /// Seeds one `UserView` row through the neutral executor.
    async fn seed_view_neutral(db: &Database, row: &ViewRow<'_>) {
        neutral_run(
            db,
            Sql::new(
                r#"INSERT INTO "BaseItems"
                   ("Id", "Type", "Name", "SortName", "ForcedSortName", "Path", "DateCreated",
                    "DateModified", "Data", "TopParentId", "IsFolder", "IsInMixedFolder",
                    "IsLocked", "IsMovie", "IsRepeat", "IsSeries", "IsVirtualItem")
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 0, 0, 0, 0, 0, 0)"#,
            ),
            vec![
                text(&guid_to_db(row.id)),
                text(stored_type_name(BaseItemKind::UserView).unwrap()),
                text(row.name),
                text(&row.name.to_lowercase()),
                text(row.name),
                text(row.path),
                text(&datetime_to_db(row.created)),
                text(&datetime_to_db(row.created)),
                text(&format!(r#"{{"ViewType":"{}"}}"#, row.view_type)),
                text(&guid_to_db(row.id)),
            ],
        )
        .await;
    }

    /// Seeds one child item (and its ancestor row) under `parent`.
    async fn seed_child_neutral(
        db: &Database,
        id: Uuid,
        kind: BaseItemKind,
        parent: Uuid,
        owner: Option<Uuid>,
    ) {
        let mut insert = Sql::new(
            r#"INSERT INTO "BaseItems"
               ("Id", "Type", "Name", "ParentId", "TopParentId", "OwnerId", "IsFolder",
                "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat", "IsSeries", "IsVirtualItem")
               VALUES (?, ?, ?, ?, ?, ?, 0, 0, 0, 0, 0, 0, 0)"#,
        );
        insert.bind(text(&guid_to_db(id)));
        insert.bind(text(stored_type_name(kind).unwrap()));
        insert.bind(text(&format!("child {id}")));
        insert.bind(text(&guid_to_db(parent)));
        insert.bind(text(&guid_to_db(parent)));
        match owner {
            Some(owner) => {
                insert.bind(text(&guid_to_db(owner)));
            }
            None => {
                insert.bind_typed(DbValue::Null, "text");
            }
        }
        neutral_exec(db, &insert).await;
        neutral_run(
            db,
            Sql::new(r#"INSERT INTO "AncestorIds" ("ItemId", "ParentItemId") VALUES (?, ?)"#),
            vec![text(&guid_to_db(id)), text(&guid_to_db(parent))],
        )
        .await;
    }

    /// Seeds the three per-user display-setting rows for one view.
    async fn seed_display_neutral(db: &Database, user: Uuid, view: Uuid, client: &str) {
        neutral_run(
            db,
            Sql::new(
                r#"INSERT INTO "DisplayPreferences" ("ChromecastVersion", "Client",
                    "EnableNextVideoInfoOverlay", "ItemId", "ScrollDirection", "ShowBackdrop",
                    "ShowSidebar", "SkipBackwardLength", "SkipForwardLength", "UserId")
                   VALUES (0, ?, 1, ?, 0, 0, 1, 10000, 30000, ?)"#,
            ),
            vec![
                text(client),
                text(&guid_to_db(view)),
                text(&guid_to_db(user)),
            ],
        )
        .await;
        neutral_run(
            db,
            Sql::new(
                r#"INSERT INTO "ItemDisplayPreferences" ("Client", "ItemId", "RememberIndexing",
                    "RememberSorting", "SortBy", "SortOrder", "UserId", "ViewType")
                   VALUES (?, ?, 0, 1, 'SortName', 0, ?, 4)"#,
            ),
            vec![
                text(client),
                text(&guid_to_db(view)),
                text(&guid_to_db(user)),
            ],
        )
        .await;
        neutral_run(
            db,
            Sql::new(
                r#"INSERT INTO "CustomItemDisplayPreferences" ("Client", "ItemId", "Key",
                    "UserId", "Value") VALUES (?, ?, 'landing', ?, 'guide')"#,
            ),
            vec![
                text(client),
                text(&guid_to_db(view)),
                text(&guid_to_db(user)),
            ],
        )
        .await;
    }

    /// Seeds one `Preferences` row.
    async fn seed_preference_neutral(db: &Database, user: Uuid, kind: PreferenceKind, value: &str) {
        neutral_run(
            db,
            Sql::new(
                r#"INSERT INTO "Preferences" ("Kind", "RowVersion", "UserId", "Value")
                   VALUES (?, 1, ?, ?)"#,
            ),
            vec![
                DbValue::Integer(i64::from(i32::from(kind))),
                text(&guid_to_db(user)),
                text(value),
            ],
        )
        .await;
    }

    /// Reads one `BaseItems` row back through the neutral executor.
    async fn fetch_item_neutral(db: &Database, id: Uuid) -> Option<BaseItemEntity> {
        let mut connection = db.acquire().await.expect("acquire");
        let mut select = Sql::new(r#"SELECT * FROM "BaseItems" WHERE "Id" = ?"#);
        select.bind(text(&guid_to_db(id)));
        let rows = connection.fetch_all(&select).await.expect("fetch item");
        rows.first().map(BaseItemEntity::from_db_row)
    }

    /// Reads every row of `sql` through the neutral executor.
    async fn neutral_query(db: &Database, sql: &Sql) -> Vec<ferrofin_db::executor::DbRow> {
        let mut connection = db.acquire().await.expect("acquire");
        connection.fetch_all(sql).await.expect("query")
    }

    /// Consolidates two view groups on whichever backend `db` is, returning
    /// everything observed (order-normalized where the SQL carries no
    /// `ORDER BY`).
    #[allow(clippy::too_many_lines)] // one linear scenario over the routine
    async fn exercise_user_views(db: &Database) -> UserViewObservations {
        let user = Uuid::from_u128(0x71);
        seed_user_neutral(db, user, "viewer").await;

        // Playlists group: the canonical view already exists beside two
        // stale ones, so nothing is promoted and the stale rows fold in.
        let canonical = named_view_id(&mode(), &metadata_path(), "playlists").expect("id");
        seed_view_neutral(
            db,
            &ViewRow {
                id: canonical,
                name: "Playlists",
                path: "/config/metadata/views/playlists",
                view_type: "playlists",
                created: at(2026, 9, 1),
            },
        )
        .await;
        let stale_named = legacy_named_view_id("/config/metadata/views/Playlists", "Playlists");
        seed_view_neutral(
            db,
            &ViewRow {
                id: stale_named,
                name: "Playlists",
                path: "/config/metadata/views/Playlists",
                view_type: "playlists",
                created: at(2025, 1, 1),
            },
        )
        .await;
        let stale_windows = Uuid::from_u128(0xB2);
        seed_view_neutral(
            db,
            &ViewRow {
                id: stale_windows,
                name: "Wiedergabelisten",
                path: r"C:\ProgramData\Jellyfin\metadata\views\playlists\",
                view_type: "playlists",
                created: at(2025, 6, 1),
            },
        )
        .await;
        let per_user = Uuid::from_u128(0xB3);
        seed_view_neutral(
            db,
            &ViewRow {
                id: per_user,
                name: "Playlists",
                path: "/config/metadata/views/000000000000000000000000000000b3",
                view_type: "playlists",
                created: at(2025, 6, 1),
            },
        )
        .await;
        let playlist = Uuid::from_u128(0xC1);
        seed_child_neutral(
            db,
            playlist,
            BaseItemKind::Playlist,
            stale_named,
            Some(stale_named),
        )
        .await;
        seed_display_neutral(db, user, canonical, "web").await;
        seed_display_neutral(db, user, stale_named, "tv").await;
        seed_display_neutral(db, user, stale_windows, "mobile").await;
        // UserData recorded under the stale view moves to the canonical id.
        {
            let mut insert = Sql::new(
                r#"INSERT INTO "UserData"
                   ("ItemId", "UserId", "CustomDataKey", "IsFavorite", "LastPlayedDate",
                    "PlayCount", "PlaybackPositionTicks", "Played")
                   VALUES (?, ?, ?, 0, ?, 0, 0, 1)"#,
            );
            insert.bind(text(&guid_to_db(stale_named)));
            insert.bind(text(&guid_to_db(user)));
            insert.bind(text(&stale_named.to_string()));
            insert.bind_typed(DbValue::Null, "text");
            neutral_exec(db, &insert).await;
        }
        // A linked-child edge naming the stale view is dropped.
        neutral_run(
            db,
            Sql::new(
                r#"INSERT INTO "LinkedChildren" ("ParentId", "SortOrder", "ChildId", "ChildType")
                   VALUES (?, 0, ?, 1)"#,
            ),
            vec![
                text(&guid_to_db(stale_windows)),
                text(&guid_to_db(playlist)),
            ],
        )
        .await;
        seed_preference_neutral(
            db,
            user,
            PreferenceKind::OrderedViews,
            &format!(
                "{},{},{},{}",
                canonical.as_hyphenated(),
                stale_named.as_hyphenated(),
                stale_windows.as_simple(),
                per_user.as_hyphenated()
            ),
        )
        .await;
        seed_preference_neutral(db, user, PreferenceKind::MyMediaExcludes, "").await;

        // Live TV group: no canonical view yet, so the stale view with the
        // most direct children is promoted onto the canonical id (children
        // beat age in `pick_source`).
        let livetv_path = "/config/metadata/views/livetv";
        let older_empty = legacy_named_view_id(livetv_path, "Live TV");
        let newer_full = legacy_named_view_id(livetv_path, "TV en direct");
        seed_view_neutral(
            db,
            &ViewRow {
                id: older_empty,
                name: "Live TV",
                path: livetv_path,
                view_type: "livetv",
                created: at(2023, 1, 1),
            },
        )
        .await;
        seed_view_neutral(
            db,
            &ViewRow {
                id: newer_full,
                name: "TV en direct",
                path: livetv_path,
                view_type: "livetv",
                created: at(2025, 1, 1),
            },
        )
        .await;
        let channel_a = Uuid::from_u128(0xE1);
        let channel_b = Uuid::from_u128(0xE2);
        seed_child_neutral(db, channel_a, BaseItemKind::LiveTvChannel, newer_full, None).await;
        seed_child_neutral(db, channel_b, BaseItemKind::LiveTvChannel, newer_full, None).await;

        let dropped = consolidate_localized_user_views(db, &mode(), &metadata_path())
            .await
            .expect("consolidate");
        let second_run = consolidate_localized_user_views(db, &mode(), &metadata_path())
            .await
            .expect("second run is a no-op");

        let canonical_row = fetch_item_neutral(db, canonical).await;
        let playlist_row = fetch_item_neutral(db, playlist).await;
        let livetv_canonical =
            named_view_id(&mode(), &metadata_path(), "livetv").expect("livetv id");
        let livetv_row = fetch_item_neutral(db, livetv_canonical).await;

        let ancestor_rows = neutral_query(
            db,
            &Sql::new(
                r#"SELECT "ItemId", "ParentItemId" FROM "AncestorIds" ORDER BY "ItemId", "ParentItemId""#,
            ),
        )
        .await;
        let ancestors: Vec<(String, String)> = ancestor_rows
            .iter()
            .filter_map(|row| {
                row.text("ItemId")
                    .zip(row.text("ParentItemId"))
                    .map(|(item, parent)| (item.to_owned(), parent.to_owned()))
            })
            .collect();

        let mut display_ids = Vec::new();
        for table in DISPLAY_SETTING_TABLES {
            let rows = neutral_query(
                db,
                &Sql::new(format!(
                    r#"SELECT "ItemId" FROM "{table}" ORDER BY "ItemId""#
                )),
            )
            .await;
            display_ids.push(
                rows.iter()
                    .filter_map(|row| row.text("ItemId"))
                    .map(str::to_owned)
                    .collect(),
            );
        }

        let preference_value = |rows: &[ferrofin_db::executor::DbRow]| {
            rows.first()
                .and_then(|row| row.text("Value"))
                .unwrap_or_default()
                .to_owned()
        };
        let mut ordered_sql =
            Sql::new(r#"SELECT "Value" FROM "Preferences" WHERE "UserId" = ?1 AND "Kind" = ?2"#);
        ordered_sql.bind(text(&guid_to_db(user)));
        ordered_sql.bind(DbValue::Integer(i64::from(i32::from(
            PreferenceKind::OrderedViews,
        ))));
        let ordered_views = preference_value(&neutral_query(db, &ordered_sql).await);
        let mut excludes_sql =
            Sql::new(r#"SELECT "Value" FROM "Preferences" WHERE "UserId" = ?1 AND "Kind" = ?2"#);
        excludes_sql.bind(text(&guid_to_db(user)));
        excludes_sql.bind(DbValue::Integer(i64::from(i32::from(
            PreferenceKind::MyMediaExcludes,
        ))));
        let my_media_excludes = preference_value(&neutral_query(db, &excludes_sql).await);

        let mut user_data_sql =
            Sql::new(r#"SELECT "ItemId", "CustomDataKey" FROM "UserData" WHERE "UserId" = ?1"#);
        user_data_sql.bind(text(&guid_to_db(user)));
        let user_data_rows = neutral_query(db, &user_data_sql).await;
        let user_data: Vec<(String, String)> = user_data_rows
            .iter()
            .filter_map(|row| {
                row.text("ItemId")
                    .zip(row.text("CustomDataKey"))
                    .map(|(item, key)| (item.to_owned(), key.to_owned()))
            })
            .collect();

        let linked_rows = neutral_query(
            db,
            &Sql::new(
                r#"SELECT "ParentId", "ChildId" FROM "LinkedChildren" ORDER BY "ParentId", "ChildId""#,
            ),
        )
        .await;
        let linked_children: Vec<(String, String)> = linked_rows
            .iter()
            .filter_map(|row| {
                row.text("ParentId")
                    .zip(row.text("ChildId"))
                    .map(|(parent, child)| (parent.to_owned(), child.to_owned()))
            })
            .collect();

        let mut livetv_children_sql =
            Sql::new(r#"SELECT "Id" FROM "BaseItems" WHERE "ParentId" = ?1 ORDER BY "Id""#);
        livetv_children_sql.bind(text(&guid_to_db(livetv_canonical)));
        let livetv_child_rows = neutral_query(db, &livetv_children_sql).await;
        let livetv_child_ids: Vec<String> = livetv_child_rows
            .iter()
            .filter_map(|row| row.text("Id"))
            .map(str::to_owned)
            .collect();

        UserViewObservations {
            dropped,
            second_run,
            canonical_name: canonical_row.as_ref().and_then(|row| row.name.clone()),
            canonical_path: canonical_row.as_ref().and_then(|row| row.path.clone()),
            canonical_created: canonical_row.as_ref().and_then(|row| row.date_created),
            stale_named_exists: fetch_item_neutral(db, stale_named).await.is_some(),
            stale_windows_exists: fetch_item_neutral(db, stale_windows).await.is_some(),
            per_user_exists: fetch_item_neutral(db, per_user).await.is_some(),
            playlist_parent: playlist_row.as_ref().and_then(|row| row.parent_id.clone()),
            playlist_top_parent: playlist_row
                .as_ref()
                .and_then(|row| row.top_parent_id.clone()),
            playlist_owner: playlist_row.as_ref().and_then(|row| row.owner_id.clone()),
            ancestors,
            display_ids,
            ordered_views,
            my_media_excludes,
            user_data,
            linked_children,
            livetv_name: livetv_row.as_ref().and_then(|row| row.name.clone()),
            livetv_path: livetv_row.as_ref().and_then(|row| row.path.clone()),
            livetv_child_ids,
            livetv_stale: vec![
                fetch_item_neutral(db, older_empty).await.is_some(),
                fetch_item_neutral(db, newer_full).await.is_some(),
            ],
            meta: db
                .meta_get(USER_VIEWS_CONSOLIDATED_META_KEY)
                .await
                .expect("meta"),
        }
    }

    /// The localized-user-view consolidation runs identically on SQLite and
    /// PostgreSQL.
    #[tokio::test]
    #[allow(clippy::too_many_lines)] // one linear scenario over both backends
    async fn user_view_repository_runs_on_both_backends() {
        use ferrofin_db::Database;
        use sqlx::Connection as _;
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT_SCHEMA: AtomicU64 = AtomicU64::new(0);

        let canonical =
            named_view_id(&mode(), &metadata_path(), "playlists").expect("playlists id");
        let livetv = named_view_id(&mode(), &metadata_path(), "livetv").expect("livetv id");
        let per_user = Uuid::from_u128(0xB3);
        let playlist = Uuid::from_u128(0xC1);
        let channel_a = Uuid::from_u128(0xE1);
        let channel_b = Uuid::from_u128(0xE2);

        let sqlite = test_db().await;
        let expected = exercise_user_views(&sqlite).await;
        assert_eq!(
            expected.dropped, 4,
            "two playlists + two livetv stale views"
        );
        assert_eq!(expected.second_run, 0, "the marker makes a rerun a no-op");
        assert_eq!(
            expected.canonical_name.as_deref(),
            Some("Playlists"),
            "the pre-existing canonical view is not overwritten"
        );
        assert_eq!(expected.canonical_created, Some(at(2026, 9, 1)));
        assert!(!expected.stale_named_exists && !expected.stale_windows_exists);
        assert!(expected.per_user_exists, "not a candidate");
        assert_eq!(
            expected.playlist_parent.as_deref(),
            Some(guid_to_db(canonical).as_str())
        );
        assert_eq!(
            expected.playlist_top_parent.as_deref(),
            Some(guid_to_db(canonical).as_str())
        );
        assert_eq!(
            expected.playlist_owner.as_deref(),
            Some(guid_to_db(canonical).as_str()),
            "the stale owner is re-owned by the canonical view"
        );
        assert_eq!(
            expected.ancestors,
            vec![
                (guid_to_db(playlist), guid_to_db(canonical)),
                (guid_to_db(channel_a), guid_to_db(livetv)),
                (guid_to_db(channel_b), guid_to_db(livetv)),
            ]
            .into_iter()
            .collect::<Vec<_>>()
        );
        assert_eq!(
            expected.display_ids,
            vec![vec![guid_to_db(canonical)]; 3],
            "the canonical rows stay, the stale rows are dropped"
        );
        assert_eq!(
            expected.ordered_views,
            format!("{},{}", canonical.as_hyphenated(), per_user.as_hyphenated()),
            "both stale ids fold into the canonical token already listed"
        );
        assert_eq!(expected.my_media_excludes, "");
        assert_eq!(
            expected.user_data,
            vec![(guid_to_db(canonical), canonical.to_string())],
            "user data moves onto the canonical id, key translated"
        );
        assert!(
            expected.linked_children.is_empty(),
            "linked-child edges naming a stale view are dropped"
        );
        assert_eq!(
            expected.livetv_name.as_deref(),
            Some("TV en direct"),
            "the stale view with the most children is promoted, not the oldest"
        );
        assert_eq!(
            expected.livetv_path.as_deref(),
            Some("%MetadataPath%/views/livetv")
        );
        assert_eq!(
            expected.livetv_child_ids,
            vec![guid_to_db(channel_a), guid_to_db(channel_b)]
        );
        assert_eq!(expected.livetv_stale, vec![false, false]);
        assert_eq!(expected.meta.as_deref(), Some("1"));

        let Ok(url) = std::env::var("FERROFIN_TEST_DATABASE_URL") else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
            return;
        };
        let schema = format!(
            "userview_{}_{}",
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
        let actual = exercise_user_views(&pg_db).await;
        drop(pg_db);
        admin
            .execute(&Sql::new(format!("DROP SCHEMA \"{schema}\" CASCADE")))
            .await
            .ok();
        assert_eq!(expected, actual, "the user-view consolidation agrees");
    }
}
