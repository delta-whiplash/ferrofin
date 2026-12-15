//! The `MediaSegments` writes of
//! [`FerrofinMediaSegmentManager`](crate::media_segment_manager::FerrofinMediaSegmentManager)
//! that replace or clear a provider's rows, and the SQL of its per-item reads.
//!
//! Every per-item statement seeks `FerrofinIX_MediaSegments_ItemId_StartTicks`
//! (migration 0052); without it each one scanned the whole table (gl-1409).

use ferrofin_db::Database;
use ferrofin_db::dialect::Sql;
use ferrofin_db::store::guid_to_db;
use ferrofin_db::transfer::Value as DbValue;
use ferrofin_model::media_segments::{MediaSegmentDto, MediaSegmentType};
use ferrofin_traits::error::ServiceError;
use uuid::Uuid;

use crate::db_error::db_err;

/// An item's rows in playback order: the index gives the order, so there is no sort.
pub(crate) const ITEM_ROWS: &str =
    r#"SELECT * FROM "MediaSegments" WHERE "ItemId" = ?1 ORDER BY "StartTicks""#;

/// How many rows an item has, counted in the index alone.
pub(crate) const ITEM_ROW_COUNT: &str =
    r#"SELECT COUNT(*) FROM "MediaSegments" WHERE "ItemId" = ?1"#;

/// The DELETE [`replace_rows`] runs per namespace, with `"Type" = ?3` when `typed`.
fn replace_delete_sql(typed: bool) -> String {
    let mut delete = String::from(
        r#"DELETE FROM "MediaSegments" WHERE "ItemId" = ?1 AND "SegmentProviderId" = ?2"#,
    );
    if typed {
        delete.push_str(r#" AND "Type" = ?3"#);
    }
    delete
}

/// Deletes `item`'s rows stored under each of `namespaces` (only those of
/// `type_filter`, when given) and inserts `segments` under `provider_id`, in one
/// write transaction, so a failure or a crash part-way leaves the previous rows
/// and a reader never sees the item with that provider's segments half replaced.
///
/// # Errors
///
/// [`ServiceError::invalid_input`] when a segment ends before it starts (nothing
/// is written), or the database error, after which nothing has changed.
pub(crate) async fn replace_rows(
    db: &Database,
    item: Uuid,
    namespaces: &[String],
    type_filter: Option<MediaSegmentType>,
    provider_id: &str,
    segments: &[MediaSegmentDto],
) -> Result<(), ServiceError> {
    debug_assert!(segments.iter().all(|segment| segment.item_id == item));
    // The producer entry points also check before publishing their cache; this one guards
    // `run_provider` and `create_stored`.
    if segments
        .iter()
        .any(|segment| segment.end_ticks < segment.start_ticks)
    {
        return Err(ServiceError::invalid_input(
            "segment end precedes its start",
        ));
    }
    let delete = replace_delete_sql(type_filter.is_some());
    let mut tx = db.begin().await.map_err(|e| db_err(e.into()))?;
    for namespace in namespaces {
        let mut statement = Sql::new(delete.clone());
        statement.bind(DbValue::Text(guid_to_db(item)));
        statement.bind(DbValue::Text(namespace.clone()));
        if let Some(kind) = type_filter {
            statement.bind(DbValue::Integer(i64::from(kind.json_value())));
        }
        tx.execute(&statement).await.map_err(|e| db_err(e.into()))?;
    }
    for segment in segments {
        let mut statement = Sql::new(
            r#"INSERT INTO "MediaSegments"
               ("Id", "EndTicks", "ItemId", "SegmentProviderId", "StartTicks", "Type")
               VALUES (?1, ?2, ?3, ?4, ?5, ?6)"#,
        );
        statement.bind(DbValue::Text(guid_to_db(segment.id)));
        statement.bind(DbValue::Integer(segment.end_ticks));
        statement.bind(DbValue::Text(guid_to_db(segment.item_id)));
        statement.bind(DbValue::Text(provider_id.to_owned()));
        statement.bind(DbValue::Integer(segment.start_ticks));
        statement.bind(DbValue::Integer(i64::from(segment.type_.json_value())));
        tx.execute(&statement).await.map_err(|e| db_err(e.into()))?;
    }
    tx.commit().await.map_err(|e| db_err(e.into()))
}

/// Deletes every item's rows stored under each of `namespaces` (only those of
/// `type_filter`, when given), in one write transaction, so a failure part-way
/// leaves every namespace's rows (gl-1401). Returns the item of each deleted row.
///
/// # Errors
///
/// The database error, or a stored item id that is not a GUID, after which
/// nothing has changed.
pub(crate) async fn clear_rows(
    db: &Database,
    namespaces: &[String],
    type_filter: Option<MediaSegmentType>,
) -> Result<Vec<Uuid>, ServiceError> {
    let mut delete = String::from(r#"DELETE FROM "MediaSegments" WHERE "SegmentProviderId" = ?1"#);
    if type_filter.is_some() {
        delete.push_str(r#" AND "Type" = ?2"#);
    }
    delete.push_str(r#" RETURNING "ItemId""#);
    let mut tx = db.begin().await.map_err(|e| db_err(e.into()))?;
    let mut items = Vec::new();
    for namespace in namespaces {
        let mut statement = Sql::new(delete.clone());
        statement.bind(DbValue::Text(namespace.clone()));
        if let Some(kind) = type_filter {
            statement.bind(DbValue::Integer(i64::from(kind.json_value())));
        }
        for row in tx
            .fetch_all(&statement)
            .await
            .map_err(|e| db_err(e.into()))?
        {
            let item = row.text("ItemId").ok_or_else(|| {
                ServiceError::Backend("a MediaSegments row lost a column".to_owned())
            })?;
            items.push(
                Uuid::parse_str(item).map_err(|error| ServiceError::backend(error.to_string()))?,
            );
        }
    }
    tx.commit().await.map_err(|e| db_err(e.into()))?;
    Ok(items)
}

#[cfg(test)]
mod tests {
    use ferrofin_db::Database;
    use ferrofin_db::dialect::Sql;
    use ferrofin_db::store::guid_to_db;
    use ferrofin_db::transfer::Value as DbValue;
    use ferrofin_model::media_segments::{MediaSegmentDto, MediaSegmentType};
    use ferrofin_traits::media_segments::MediaSegmentManager as _;
    use uuid::Uuid;

    use super::{ITEM_ROW_COUNT, ITEM_ROWS, clear_rows, replace_delete_sql, replace_rows};
    use crate::media_segment_manager::FerrofinMediaSegmentManager;
    use crate::test_support::{library_manager_over, test_db};

    const INDEX: &str = "FerrofinIX_MediaSegments_ItemId_StartTicks (ItemId=?)";

    /// `EXPLAIN QUERY PLAN` for `sql`, one `detail` per step.
    async fn query_plan(db: &ferrofin_db::Database, sql: &str) -> Vec<String> {
        sqlx::query_as::<_, (i64, i64, i64, String)>(sqlx::AssertSqlSafe(format!(
            "EXPLAIN QUERY PLAN {sql}"
        )))
        .fetch_all(db.pool())
        .await
        .expect("explain query plan")
        .into_iter()
        .map(|(_, _, _, detail)| detail)
        .collect()
    }

    /// `GET /MediaSegments/{itemId}` and `PlaybackInfo`'s `HasSegments` read one
    /// item's rows at every playback start, and a provider's replace deletes them
    /// inside the writer's transaction: each seeks the item on the index (the read
    /// in index order, the count in the index alone), never scanning the table or
    /// sorting.
    #[tokio::test]
    async fn per_item_statements_seek_the_item_index() {
        let db = test_db().await;
        let seek = format!("SEARCH MediaSegments USING INDEX {INDEX}");
        let count = format!("SEARCH MediaSegments USING COVERING INDEX {INDEX}");
        for (sql, plan) in [
            (ITEM_ROWS.to_owned(), &seek),
            (ITEM_ROW_COUNT.to_owned(), &count),
            (replace_delete_sql(false), &seek),
            (replace_delete_sql(true), &seek),
        ] {
            assert_eq!(query_plan(&db, &sql).await, [plan.as_str()], "{sql}");
        }
    }

    /// One stored segment as read back: `(id, provider, type, start, end)`.
    type Observed = (Uuid, String, MediaSegmentType, i64, i64);

    /// What one run of the repository round trip observes.
    #[derive(Debug, PartialEq)]
    struct RepositoryObservations {
        /// After the first wholesale replace, in start order.
        after_first_replace: Vec<Observed>,
        /// After a wholesale replace with a single different segment.
        after_wholesale: Vec<Observed>,
        /// After typed replaces and a namespace-less insert.
        after_typed: Vec<Observed>,
        /// Whether an end-before-start replace failed, and the rows after it.
        invalid_rejected: bool,
        after_invalid: Vec<Observed>,
        /// After an empty wholesale replace.
        after_empty_replace: Vec<Observed>,
        /// The segment `create_segment` returned, and the other item after it.
        created: MediaSegmentDto,
        other_after_create: Vec<Observed>,
        has_created: bool,
        has_cleared: bool,
        /// Items a typed clear that matches nothing returned, and the rows after.
        clear_no_match: Vec<Uuid>,
        other_after_no_match_clear: Vec<Observed>,
        /// Items a typed clear that matches returned, and the rows after.
        clear_typed: Vec<Uuid>,
        other_after_typed_clear: Vec<Observed>,
        /// The first item after `replace_producer_segments`.
        after_manager_replace: Vec<Observed>,
        /// Both items after `delete_all_provider_segments` (the manager's
        /// `clear_rows` path).
        after_manager_clear: (Vec<Observed>, Vec<Observed>),
        has_after_manager_clear: (bool, bool),
        /// Items an untyped `clear_rows` returned (sorted: `RETURNING` order
        /// is not promised), and both items after it.
        clear_all: Vec<Uuid>,
        after_clear_all: (Vec<Observed>, Vec<Observed>),
    }

    /// One segment fixture.
    fn seg(id: Uuid, item: Uuid, kind: MediaSegmentType, start: i64, end: i64) -> MediaSegmentDto {
        MediaSegmentDto {
            id,
            item_id: item,
            type_: kind,
            start_ticks: start,
            end_ticks: end,
        }
    }

    /// Reads one item's rows through [`ITEM_ROWS`] — the exact statement the
    /// manager's `rows()` runs — hydrated from the neutral row.
    async fn read_item(db: &Database, item: Uuid) -> Vec<Observed> {
        let mut statement = Sql::new(ITEM_ROWS);
        statement.bind(DbValue::Text(guid_to_db(item)));
        let mut connection = db.acquire().await.expect("acquire");
        let rows = connection.fetch_all(&statement).await.expect("read item");
        rows.iter()
            .map(|row| {
                (
                    Uuid::parse_str(row.text("Id").expect("Id")).expect("segment id"),
                    row.text("SegmentProviderId").expect("provider").to_owned(),
                    MediaSegmentType::from_json_value(
                        i32::try_from(row.integer("Type").expect("Type")).expect("type fits i32"),
                    ),
                    row.integer("StartTicks").expect("StartTicks"),
                    row.integer("EndTicks").expect("EndTicks"),
                )
            })
            .collect()
    }

    /// Replaces wholesale (including empty), rejects an invalid segment,
    /// clears by namespace and type, and drives the manager's
    /// `create_segment` / `replace_producer_segments` /
    /// `delete_all_provider_segments` paths over the same rows.
    #[allow(clippy::too_many_lines)] // one linear two-backend scenario
    async fn exercise_repository(db: &Database) -> RepositoryObservations {
        let item = Uuid::from_u128(0x5E61_0001);
        let other = Uuid::from_u128(0x5E61_0002);
        let intro = Uuid::from_u128(0x5E61_0011);
        let outro = Uuid::from_u128(0x5E61_0012);
        let recap = Uuid::from_u128(0x5E61_0013);
        let preview = Uuid::from_u128(0x5E61_0014);
        let commercial = Uuid::from_u128(0x5E61_0015);
        let other_intro = Uuid::from_u128(0x5E61_0016);
        let other_preview = Uuid::from_u128(0x5E61_0017);

        replace_rows(
            db,
            item,
            &["prov".to_owned()],
            None,
            "prov",
            &[
                seg(outro, item, MediaSegmentType::Outro, 900, 1000),
                seg(intro, item, MediaSegmentType::Intro, 0, 100),
            ],
        )
        .await
        .expect("first replace");
        let after_first_replace = read_item(db, item).await;

        replace_rows(
            db,
            item,
            &["prov".to_owned()],
            None,
            "prov",
            &[seg(recap, item, MediaSegmentType::Recap, 450, 550)],
        )
        .await
        .expect("wholesale replace");
        let after_wholesale = read_item(db, item).await;

        // A typed replace deletes only that type's rows: the recap goes, the
        // preview is inserted.
        replace_rows(
            db,
            item,
            &["prov".to_owned()],
            Some(MediaSegmentType::Recap),
            "prov",
            &[seg(preview, item, MediaSegmentType::Preview, 10, 20)],
        )
        .await
        .expect("typed replace");
        // No namespaces: a pure insert, as `create_stored` calls it.
        replace_rows(
            db,
            item,
            &[],
            None,
            "prov",
            &[seg(intro, item, MediaSegmentType::Intro, 0, 100)],
        )
        .await
        .expect("insert only");
        // A typed replace whose type is absent deletes nothing.
        replace_rows(
            db,
            item,
            &["prov".to_owned()],
            Some(MediaSegmentType::Recap),
            "prov",
            &[seg(
                commercial,
                item,
                MediaSegmentType::Commercial,
                200,
                300,
            )],
        )
        .await
        .expect("typed replace without a match");
        let after_typed = read_item(db, item).await;

        let invalid_rejected = replace_rows(
            db,
            item,
            &["prov".to_owned()],
            None,
            "prov",
            &[seg(recap, item, MediaSegmentType::Recap, 300, 200)],
        )
        .await
        .is_err();
        let after_invalid = read_item(db, item).await;

        replace_rows(db, item, &["prov".to_owned()], None, "prov", &[])
            .await
            .expect("empty replace");
        let after_empty_replace = read_item(db, item).await;

        let mgr = FerrofinMediaSegmentManager::new(db.clone(), library_manager_over(db.clone()));
        let created = mgr
            .create_segment(
                &seg(other_intro, other, MediaSegmentType::Intro, 0, 100),
                "prov",
            )
            .await
            .expect("create segment");
        let other_after_create = read_item(db, other).await;
        let has_created = mgr.has_segments(other).await.expect("has created");
        let has_cleared = mgr.has_segments(item).await.expect("has cleared");

        replace_rows(
            db,
            other,
            &["other".to_owned()],
            None,
            "other",
            &[seg(other_preview, other, MediaSegmentType::Preview, 50, 60)],
        )
        .await
        .expect("seed other provider");
        let mut clear_no_match =
            clear_rows(db, &["other".to_owned()], Some(MediaSegmentType::Intro))
                .await
                .expect("clear no match");
        clear_no_match.sort();
        let other_after_no_match_clear = read_item(db, other).await;
        let mut clear_typed =
            clear_rows(db, &["other".to_owned()], Some(MediaSegmentType::Preview))
                .await
                .expect("clear typed");
        clear_typed.sort();
        let other_after_typed_clear = read_item(db, other).await;

        mgr.replace_producer_segments(
            item,
            "prov",
            None,
            &[
                seg(outro, item, MediaSegmentType::Outro, 900, 1000),
                seg(commercial, item, MediaSegmentType::Commercial, 500, 600),
            ],
        )
        .await
        .expect("manager replace");
        let after_manager_replace = read_item(db, item).await;

        mgr.delete_all_provider_segments("prov", None)
            .await
            .expect("manager clear all");
        let after_manager_clear = (read_item(db, item).await, read_item(db, other).await);
        let has_after_manager_clear = (
            mgr.has_segments(item).await.expect("has after clear"),
            mgr.has_segments(other).await.expect("has after clear"),
        );

        replace_rows(
            db,
            item,
            &["prov".to_owned()],
            None,
            "prov",
            &[seg(intro, item, MediaSegmentType::Intro, 0, 100)],
        )
        .await
        .expect("reseed first item");
        replace_rows(
            db,
            other,
            &["prov".to_owned()],
            None,
            "prov",
            &[seg(other_intro, other, MediaSegmentType::Intro, 0, 100)],
        )
        .await
        .expect("reseed other item");
        let mut clear_all = clear_rows(db, &["prov".to_owned()], None)
            .await
            .expect("clear all");
        clear_all.sort();
        let after_clear_all = (read_item(db, item).await, read_item(db, other).await);

        RepositoryObservations {
            after_first_replace,
            after_wholesale,
            after_typed,
            invalid_rejected,
            after_invalid,
            after_empty_replace,
            created,
            other_after_create,
            has_created,
            has_cleared,
            clear_no_match,
            other_after_no_match_clear,
            clear_typed,
            other_after_typed_clear,
            after_manager_replace,
            after_manager_clear,
            has_after_manager_clear,
            clear_all,
            after_clear_all,
        }
    }

    /// `replace_rows` and `clear_rows` run identically on SQLite and
    /// PostgreSQL, including through the manager's write paths.
    #[tokio::test]
    #[allow(clippy::too_many_lines)] // one linear two-backend scenario
    async fn media_segment_repository_runs_on_both_backends() {
        let item = Uuid::from_u128(0x5E61_0001);
        let other = Uuid::from_u128(0x5E61_0002);
        let intro = Uuid::from_u128(0x5E61_0011);
        let outro = Uuid::from_u128(0x5E61_0012);
        let other_intro = Uuid::from_u128(0x5E61_0016);

        let sqlite = test_db().await;
        let expected = exercise_repository(&sqlite).await;
        assert_eq!(
            expected
                .after_first_replace
                .iter()
                .map(|row| row.0)
                .collect::<Vec<_>>(),
            [intro, outro],
            "rows come back in start order, not insertion order"
        );
        assert_eq!(
            expected.after_wholesale.len(),
            1,
            "the wholesale replace kept one"
        );
        assert_eq!(
            expected
                .after_typed
                .iter()
                .map(|row| row.0)
                .collect::<Vec<_>>(),
            [
                intro,
                Uuid::from_u128(0x5E61_0014),
                Uuid::from_u128(0x5E61_0015)
            ],
            "typed replaces delete only their type"
        );
        assert!(expected.invalid_rejected, "end before start is rejected");
        assert_eq!(
            expected.after_invalid, expected.after_typed,
            "a rejected replace writes nothing"
        );
        assert_eq!(expected.after_empty_replace, Vec::new());
        assert_eq!(expected.created.id, other_intro);
        assert_eq!(
            expected
                .other_after_create
                .iter()
                .map(|row| row.0)
                .collect::<Vec<_>>(),
            [other_intro]
        );
        assert!(expected.has_created);
        assert!(!expected.has_cleared);
        assert_eq!(expected.clear_no_match, Vec::<Uuid>::new());
        assert_eq!(expected.other_after_no_match_clear.len(), 2);
        assert_eq!(expected.clear_typed, [other]);
        assert_eq!(expected.other_after_typed_clear.len(), 1);
        assert_eq!(expected.after_manager_replace.len(), 2);
        assert_eq!(
            expected.after_manager_clear,
            (Vec::new(), Vec::new()),
            "the manager clear emptied both items"
        );
        assert_eq!(expected.has_after_manager_clear, (false, false));
        assert_eq!(expected.clear_all, [item, other]);
        assert_eq!(expected.after_clear_all, (Vec::new(), Vec::new()));

        let Some(test) = crate::postgres_backend_tests::PostgresTest::new().await else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
            return;
        };
        let actual = exercise_repository(&test.db).await;
        test.cleanup().await;
        assert_eq!(expected, actual, "the repository round trip agrees");
    }
}
