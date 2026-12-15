//! Cross-backend executor tests, and the harness every future PostgreSQL port
//! uses.
//!
//! The PostgreSQL leg runs only when `FERROFIN_TEST_DATABASE_URL` names a
//! disposable server; the SQLite leg always runs. Each PostgreSQL test owns a
//! schema built from the SQLite migration chain, so it can run in parallel.

use ferrofin_db::Database;
use ferrofin_db::backend::DbDialect;
use ferrofin_db::dialect::Sql;
use ferrofin_db::executor::{DbConnection, DbExec};
use ferrofin_db::transfer::Value;
use std::sync::atomic::{AtomicU64, Ordering};

/// Per-process schema counter: under `cargo test` (threads, one process) every
/// test would otherwise share `core_{pid}` and drop each other's schemas.
static NEXT_SCHEMA: AtomicU64 = AtomicU64::new(0);

/// A PostgreSQL database for one test, with its schema name to clean up.
pub(crate) struct PostgresTest {
    pub(crate) db: Database,
    pub(crate) schema: String,
    pub(crate) url: String,
}

impl PostgresTest {
    /// Opens a PostgreSQL database whose schema is the translation of the
    /// SQLite chain, or `None` without `FERROFIN_TEST_DATABASE_URL`.
    pub(crate) async fn new() -> Option<Self> {
        use sqlx::{AssertSqlSafe, Connection as _};
        let url = std::env::var("FERROFIN_TEST_DATABASE_URL").ok()?;
        let schema = format!(
            "core_{}_{}",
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
        drop(connection);
        // The translated DDL alone starts empty; a production baseline also
        // carries the rows the chain seeds (the placeholder item,
        // `FerrofinMeta`'s values). Copy them from the migrated SQLite side
        // so this schema starts in the same seeded state.
        {
            let pool = db.postgres_pool().expect("postgres pool");
            let mut pg_connection = pool.acquire().await.expect("acquire postgres");
            ferrofin_db::transfer::copy_seeded_tables_to_postgres(
                sqlite.pool(),
                &mut pg_connection,
            )
            .await
            .expect("copy seed rows");
        }
        Some(Self { db, schema, url })
    }

    /// Drops the schema.
    pub(crate) async fn cleanup(self) {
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

/// Inserts, reads, commits and rolls back one `FerrofinMeta` row through
/// whichever backend `db` is.
async fn exercise(db: &Database) {
    let mut transaction = db.begin().await.expect("begin");
    let mut insert = Sql::new(
        r#"INSERT INTO "FerrofinMeta" ("Key", "Value") VALUES (?, ?)
           ON CONFLICT("Key") DO UPDATE SET "Value" = excluded."Value""#,
    );
    insert
        .bind(Value::Text("port".to_owned()))
        .bind(Value::Text("done".to_owned()));
    transaction.execute(&insert).await.expect("insert");
    transaction.commit().await.expect("commit");

    let mut connection = db.acquire().await.expect("acquire");
    let mut select = Sql::new(r#"SELECT "Value" FROM "FerrofinMeta" WHERE "Key" = ?"#);
    select.bind(Value::Text("port".to_owned()));
    let rows = connection.fetch_all(&select).await.expect("select");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].text("Value"), Some("done"));
    // Release the connection: an in-memory SQLite pool has exactly one.
    drop(connection);

    // A rolled-back row is gone.
    let mut transaction = db.begin().await.expect("begin");
    let mut insert = Sql::new(r#"INSERT INTO "FerrofinMeta" ("Key", "Value") VALUES (?, ?)"#);
    insert
        .bind(Value::Text("rolled".to_owned()))
        .bind(Value::Text("back".to_owned()));
    transaction.execute(&insert).await.expect("insert");
    transaction.rollback().await.expect("rollback");
    let mut connection = db.acquire().await.expect("acquire");
    let mut select = Sql::new(r#"SELECT "Value" FROM "FerrofinMeta" WHERE "Key" = ?"#);
    select.bind(Value::Text("rolled".to_owned()));
    let rows = connection.fetch_all(&select).await.expect("select");
    assert!(rows.is_empty(), "a rolled-back row survived");
}

#[tokio::test]
async fn sqlite_round_trips_a_transaction() {
    let db = Database::connect_in_memory().await.expect("sqlite");
    db.run_migrations().await.expect("migrate");
    exercise(&db).await;
}

#[tokio::test]
async fn postgres_round_trips_a_transaction() {
    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    assert_eq!(test.db.dialect(), DbDialect::Postgres);
    exercise(&test.db).await;
    test.cleanup().await;
}

/// The rows the chain seeds must be there before any test body runs: the
/// harness copies them from its migrated SQLite side, as a production
/// baseline does, instead of starting from the translated DDL alone.
#[tokio::test]
async fn postgres_harness_schema_starts_seeded_like_sqlite() {
    async fn seeded_rows(db: &Database) -> (Vec<String>, Vec<String>) {
        let mut connection = db.acquire().await.expect("acquire");
        let meta = connection
            .fetch_all(&Sql::new(
                r#"SELECT "Key" AS "K", "Value" AS "V" FROM "FerrofinMeta" ORDER BY "Key""#,
            ))
            .await
            .expect("read meta");
        let meta: Vec<String> = meta
            .iter()
            .map(|row| {
                format!(
                    "{}={}",
                    row.text("K").unwrap_or_default(),
                    row.text("V").unwrap_or_default()
                )
            })
            .collect();
        let placeholders = connection
            .fetch_all(&Sql::new(
                r#"SELECT "Id" AS "I", "Type" AS "T" FROM "BaseItems"
                   WHERE "Type" = 'PLACEHOLDER' ORDER BY "Id""#,
            ))
            .await
            .expect("read placeholder");
        let placeholders: Vec<String> = placeholders
            .iter()
            .map(|row| {
                format!(
                    "{}:{}",
                    row.text("I").unwrap_or_default(),
                    row.text("T").unwrap_or_default()
                )
            })
            .collect();
        (meta, placeholders)
    }

    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let expected = seeded_rows(&sqlite).await;
    assert_eq!(
        expected.1.len(),
        1,
        "non-vacuity: SQLite seeds one placeholder"
    );
    assert!(
        !expected.0.is_empty(),
        "non-vacuity: SQLite seeds FerrofinMeta"
    );

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = seeded_rows(&test.db).await;
    test.cleanup().await;
    assert_eq!(expected, actual, "the harness schema is seeded like SQLite");
}

/// Seeds two people, maps one of them to an item, and deletes both through the
/// ported function: only the unmapped one goes.
async fn exercise_delete_credits(db: &Database) {
    use crate::people_repository::delete_credits_without_mapping;

    let mut connection = db.acquire().await.expect("acquire");
    connection
        .execute(&Sql::new(r#"DELETE FROM "PeopleBaseItemMap""#))
        .await
        .expect("clear map");
    connection
        .execute(&Sql::new(r#"DELETE FROM "Peoples""#))
        .await
        .expect("clear peoples");
    for (id, name) in [("person-1", "Mapped"), ("person-2", "Unmapped")] {
        let mut insert =
            Sql::new(r#"INSERT INTO "Peoples" ("Id", "Name", "PersonType") VALUES (?, ?, ?)"#);
        insert
            .bind(Value::Text(id.to_owned()))
            .bind(Value::Text(name.to_owned()))
            .bind_typed(Value::Null, "text");
        connection.execute(&insert).await.expect("person");
    }
    // The FK target, with BaseItems' nine NOT NULL columns and no default.
    let item = "test-item-1";
    let mut insert_item = Sql::new(
        r#"INSERT INTO "BaseItems"
           ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
            "IsSeries", "IsVirtualItem", "Type")
           VALUES (?, 0, 0, 0, 0, 0, 0, 0, ?)"#,
    );
    insert_item
        .bind(Value::Text(item.to_owned()))
        .bind(Value::Text("Movie".to_owned()));
    connection.execute(&insert_item).await.expect("item");
    let mut mapping = Sql::new(
        r#"INSERT INTO "PeopleBaseItemMap" ("ItemId", "PeopleId", "Role", "ListOrder", "SortOrder")
           VALUES (?, ?, ?, ?, ?)"#,
    );
    mapping
        .bind(Value::Text(item.to_owned()))
        .bind(Value::Text("person-1".to_owned()))
        .bind(Value::Text("Actor".to_owned()))
        .bind(Value::Integer(0))
        .bind(Value::Integer(0));
    connection.execute(&mapping).await.expect("mapping");

    delete_credits_without_mapping(
        &mut connection,
        &["person-1".to_owned(), "person-2".to_owned()],
    )
    .await
    .expect("delete");

    let rows = connection
        .fetch_all(&Sql::new(r#"SELECT "Id" FROM "Peoples" ORDER BY "Id""#))
        .await
        .expect("select");
    let ids: Vec<&str> = rows.iter().filter_map(|row| row.text("Id")).collect();
    assert_eq!(ids, vec!["person-1"], "only the mapped person stays");
}

#[tokio::test]
async fn delete_credits_without_mapping_keeps_only_mapped_people() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_delete_credits(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_delete_credits(&test.db).await;
    test.cleanup().await;
}

/// Inserts one credit row through the ported function and reads it back.
async fn exercise_insert_credits(db: &Database) {
    use std::collections::HashMap;

    use ferrofin_db::entities::base_items::PeopleEntity;

    use crate::people_repository::insert_credit_rows;

    let mut connection = db.acquire().await.expect("acquire");
    connection
        .execute(&Sql::new(r#"DELETE FROM "PeopleBaseItemMap""#))
        .await
        .expect("clear map");
    connection
        .execute(&Sql::new(r#"DELETE FROM "Peoples""#))
        .await
        .expect("clear peoples");
    connection
        .execute(&Sql::new(
            r#"DELETE FROM "BaseItems" WHERE "Id" = 'test-item-1'"#,
        ))
        .await
        .expect("clear item");

    let mut person =
        Sql::new(r#"INSERT INTO "Peoples" ("Id", "Name", "PersonType") VALUES (?, ?, ?)"#);
    person
        .bind(Value::Text("person-1".to_owned()))
        .bind(Value::Text("Alice".to_owned()))
        .bind_typed(Value::Null, "text");
    connection.execute(&person).await.expect("person");

    let mut item = Sql::new(
        r#"INSERT INTO "BaseItems"
           ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
            "IsSeries", "IsVirtualItem", "Type")
           VALUES (?, 0, 0, 0, 0, 0, 0, 0, ?)"#,
    );
    item.bind(Value::Text(
        "11111111-1111-1111-1111-111111111111".to_owned(),
    ))
    .bind(Value::Text("Movie".to_owned()));
    connection.execute(&item).await.expect("item");

    let credit = PeopleEntity {
        name: "Alice".to_owned(),
        role: Some("Hero".to_owned()),
        sort_order: Some(3),
        ..PeopleEntity::default()
    };
    let people_ids = vec!["person-1".to_owned()];
    let credits = vec![&credit];
    insert_credit_rows(
        &mut connection,
        uuid::Uuid::parse_str("11111111-1111-1111-1111-111111111111").expect("uuid"),
        &people_ids,
        &credits,
        &HashMap::new(),
    )
    .await
    .expect("insert credits");

    let rows = connection
        .fetch_all(&Sql::new(
            r#"SELECT "PeopleId", "Role", "ListOrder", "SortOrder" FROM "PeopleBaseItemMap""#,
        ))
        .await
        .expect("select");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].text("PeopleId"), Some("person-1"));
    assert_eq!(rows[0].text("Role"), Some("Hero"));
    assert_eq!(rows[0].integer("SortOrder"), Some(3));
}

/// The `NOCASE` dedup: an ASCII case difference matches a stored person, a
/// non-ASCII one does not (SQLite's `NOCASE` folds `A-Z` only).
async fn exercise_people_rows(db: &Database) {
    use ferrofin_db::entities::base_items::PeopleEntity;

    use crate::people_repository::peoples_rows_for_write;

    let mut connection = db.acquire().await.expect("acquire");
    connection
        .execute(&Sql::new(r#"DELETE FROM "PeopleBaseItemMap""#))
        .await
        .expect("clear map");
    connection
        .execute(&Sql::new(r#"DELETE FROM "Peoples""#))
        .await
        .expect("clear peoples");
    for (id, name) in [("stored-alice", "Alice"), ("stored-elodie", "Élodie")] {
        let mut insert =
            Sql::new(r#"INSERT INTO "Peoples" ("Id", "Name", "PersonType") VALUES (?, ?, ?)"#);
        insert
            .bind(Value::Text(id.to_owned()))
            .bind(Value::Text(name.to_owned()))
            .bind(Value::Text("Actor".to_owned()));
        connection.execute(&insert).await.expect("stored person");
    }

    let alice = PeopleEntity {
        name: "alice".to_owned(),
        person_type: Some("Actor".to_owned()),
        ..PeopleEntity::default()
    };
    let ids = peoples_rows_for_write(&mut connection, &[&alice])
        .await
        .expect("ascii lookup");
    assert_eq!(ids, vec!["stored-alice".to_owned()], "NOCASE matches A-Z");

    let elodie = PeopleEntity {
        name: "élodie".to_owned(),
        person_type: Some("Actor".to_owned()),
        ..PeopleEntity::default()
    };
    let ids = peoples_rows_for_write(&mut connection, &[&elodie])
        .await
        .expect("non-ascii lookup");
    assert_ne!(
        ids,
        vec!["stored-elodie".to_owned()],
        "NOCASE is ASCII-only: É is not é"
    );

    let rows = connection
        .fetch_all(&Sql::new(r#"SELECT "Id" FROM "Peoples""#))
        .await
        .expect("select");
    assert_eq!(rows.len(), 3, "Élodie and élodie are two rows");
}

/// Materializes a person item through the ported function.
async fn exercise_person_items(db: &Database) {
    use ferrofin_db::entities::base_items::PeopleEntity;

    use crate::people_repository::FerrofinPeopleRepository;

    let mut connection = db.acquire().await.expect("acquire");
    connection
        .execute(&Sql::new(r#"DELETE FROM "PeopleBaseItemMap""#))
        .await
        .expect("clear map");
    connection
        .execute(&Sql::new(r#"DELETE FROM "Peoples""#))
        .await
        .expect("clear peoples");
    connection
        .execute(&Sql::new(
            r#"DELETE FROM "BaseItems" WHERE "Id" = 'person-1'"#,
        ))
        .await
        .expect("clear item");

    let repository = FerrofinPeopleRepository::new(db.clone());
    let person = PeopleEntity {
        name: "Alice".to_owned(),
        person_type: Some("Actor".to_owned()),
        ..PeopleEntity::default()
    };
    let items = repository
        .person_items_for_write(&mut connection, &[&person], &["person-1".to_owned()])
        .await
        .expect("person items");
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].0, "person-1");

    let rows = connection
        .fetch_all(&Sql::new(
            r#"SELECT "Type", "Name", "SortName" FROM "BaseItems" WHERE "Id" = 'person-1'"#,
        ))
        .await
        .expect("select");
    assert_eq!(rows.len(), 1, "one person item");
    assert!(
        rows[0]
            .text("Type")
            .is_some_and(|kind| kind.ends_with("Person")),
        "{:?}",
        rows[0].text("Type")
    );
    assert_eq!(rows[0].text("Name"), Some("Alice"));
    assert_eq!(rows[0].text("SortName"), Some("Alice"));
}

/// The by-name identity resolution: an older derived id is returned only when
/// its item row exists.
async fn exercise_resolved_person(db: &Database) {
    use crate::item_type_lookup::{self, IdDerivation};
    use crate::people_repository::FerrofinPeopleRepository;
    use ferrofin_model::data::BaseItemKind;

    const PERSON_TYPE: &str = "MediaBrowser.Controller.Entities.Person";
    let temporary = tempfile::tempdir().expect("tempdir");
    let program_data = temporary.path().to_string_lossy().into_owned();
    let root = temporary
        .path()
        .join("metadata/People")
        .to_string_lossy()
        .into_owned();
    let mode = IdDerivation::Jellyfin {
        program_data_path: Some(program_data),
    };
    let repository =
        FerrofinPeopleRepository::new(db.clone()).with_identity(mode.clone(), root.clone());
    let name = "İlhan";
    let path = item_type_lookup::person_path(&root, name);
    let previous = item_type_lookup::previous_by_name_item_id(&mode, BaseItemKind::Person, &path)
        .map(ferrofin_db::store::guid_to_db)
        .expect("a previous id");

    let mut connection = db.acquire().await.expect("acquire");
    let mut clear = Sql::new(r#"DELETE FROM "BaseItems" WHERE "Id" = ?"#);
    clear.bind(Value::Text(previous.clone()));
    connection.execute(&clear).await.expect("clear");

    let resolved = repository
        .resolved_person_item_id(&mut connection, name)
        .await
        .expect("resolved");
    assert!(resolved.is_some());
    assert_ne!(
        resolved.as_deref(),
        Some(previous.as_str()),
        "a missing row is not returned"
    );

    let mut insert = Sql::new(
        r#"INSERT INTO "BaseItems"
           ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
            "IsSeries", "IsVirtualItem", "Type")
           VALUES (?, 0, 0, 0, 0, 0, 0, 0, ?)"#,
    );
    insert
        .bind(Value::Text(previous.clone()))
        .bind(Value::Text(PERSON_TYPE.to_owned()));
    connection.execute(&insert).await.expect("item");

    let resolved = repository
        .resolved_person_item_id(&mut connection, name)
        .await
        .expect("resolved");
    assert_eq!(
        resolved.as_deref(),
        Some(previous.as_str()),
        "the stored row wins"
    );
}

/// Runs the whole `update_people` transaction on whichever backend `db` is:
/// credits are written, people rows created, and the item's map rebuilt.
async fn exercise_update_people(db: &Database) {
    use ferrofin_db::entities::base_items::PeopleEntity;
    use ferrofin_traits::persistence::PeopleRepository as _;

    use crate::people_repository::FerrofinPeopleRepository;

    let item = "11111111-1111-1111-1111-111111111111";
    let mut connection = db.acquire().await.expect("acquire");
    for table in ["PeopleBaseItemMap", "Peoples"] {
        connection
            .execute(&Sql::new(format!("DELETE FROM \"{table}\"")))
            .await
            .expect("clear");
    }
    connection
        .execute(&Sql::new(format!(
            r#"DELETE FROM "BaseItems" WHERE "Id" = '{item}'"#
        )))
        .await
        .expect("clear item");
    let mut insert = Sql::new(
        r#"INSERT INTO "BaseItems"
           ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
            "IsSeries", "IsVirtualItem", "Type")
           VALUES (?, 0, 0, 0, 0, 0, 0, 0, ?)"#,
    );
    insert
        .bind(Value::Text(item.to_owned()))
        .bind(Value::Text("Movie".to_owned()));
    connection.execute(&insert).await.expect("item");
    drop(connection);

    let repository = FerrofinPeopleRepository::new(db.clone());
    let people = vec![
        PeopleEntity {
            name: "Alice".to_owned(),
            person_type: Some("Actor".to_owned()),
            role: Some("Hero".to_owned()),
            sort_order: Some(1),
            ..PeopleEntity::default()
        },
        PeopleEntity {
            name: "Bob".to_owned(),
            person_type: Some("Director".to_owned()),
            ..PeopleEntity::default()
        },
    ];
    let written = repository
        .update_people(uuid::Uuid::parse_str(item).expect("uuid"), &people)
        .await
        .expect("update people");
    assert_eq!(written.len(), 2);

    let mut connection = db.acquire().await.expect("acquire");
    let credits = connection
        .fetch_all(&Sql::new(
            r#"SELECT "Role" FROM "PeopleBaseItemMap" ORDER BY "ListOrder""#,
        ))
        .await
        .expect("credits");
    assert_eq!(credits.len(), 2, "one credit per person");
    assert_eq!(credits[0].text("Role"), Some("Hero"));
    let persons = connection
        .fetch_all(&Sql::new(r#"SELECT "Name" FROM "Peoples" ORDER BY "Name""#))
        .await
        .expect("people");
    let names: Vec<&str> = persons.iter().filter_map(|row| row.text("Name")).collect();
    assert_eq!(names, vec!["Alice", "Bob"]);
}

/// The Intro Skipper segment reads, including the `json_each` id expansion.
async fn exercise_intro_skipper(db: &Database) {
    use ferrofin_traits::intro_skipper::IntroSkipperStore as _;

    use crate::intro_skipper_repository::FerrofinIntroSkipperStore;

    let first = uuid::Uuid::new_v4();
    let second = uuid::Uuid::new_v4();
    let mut connection = db.acquire().await.expect("acquire");
    connection
        .execute(&Sql::new(r#"DELETE FROM "FerrofinIntroSkipperSegments""#))
        .await
        .expect("clear");
    for id in [first, second] {
        let mut insert = Sql::new(
            r#"INSERT INTO "FerrofinIntroSkipperSegments" ("ItemId", "Type", "Start", "End")
               VALUES (?, ?, ?, ?)"#,
        );
        insert
            .bind(Value::Text(id.to_string()))
            .bind(Value::Integer(0))
            .bind(Value::Real(1.5))
            .bind(Value::Real(30.0));
        connection.execute(&insert).await.expect("segment");
    }
    drop(connection);

    let store = FerrofinIntroSkipperStore::new(db.clone());
    let one = store.segments(first).await.expect("segments");
    assert_eq!(one.len(), 1);
    assert_eq!(one[0].item_id, first);
    assert!((one[0].start - 1.5).abs() < f64::EPSILON);

    let many = store
        .segments_of(&[first, second])
        .await
        .expect("segments_of");
    assert_eq!(many.len(), 2);
    assert_eq!(many[&first].len(), 1);
    assert_eq!(many[&second].len(), 1);
}

/// The Intro Skipper writes: season actions, exclusions, settled ids and a
/// season reset, each read back through the store.
#[allow(clippy::too_many_lines)] // one linear scenario over the store
async fn exercise_intro_skipper_writes(db: &Database) {
    use ferrofin_model::intro_skipper::{AnalysisMode, AnalyzerAction};
    use ferrofin_model::json::enums::JsonEnum as _;
    use ferrofin_traits::intro_skipper::IntroSkipperStore as _;
    use ferrofin_traits::intro_skipper::StoredSegment;

    use crate::intro_skipper_repository::FerrofinIntroSkipperStore;

    let store = FerrofinIntroSkipperStore::new(db.clone());
    let season = uuid::Uuid::new_v4();
    let episode = uuid::Uuid::new_v4();
    let mode = AnalysisMode::from_discriminant(0);
    let action = AnalyzerAction::from_discriminant(0);

    store
        .set_analyzer_actions(season, &[(mode, action)])
        .await
        .expect("actions");
    let states = store.season_states(season).await.expect("states");
    assert_eq!(states[&mode].action, action);

    store
        .set_excluded(season, episode, true)
        .await
        .expect("exclude");
    assert!(
        store
            .excluded_episodes(season)
            .await
            .expect("excluded")
            .contains(&episode)
    );
    store
        .set_excluded(season, episode, false)
        .await
        .expect("include");
    assert!(
        !store
            .excluded_episodes(season)
            .await
            .expect("excluded")
            .contains(&episode)
    );

    store
        .record_settled(season, &[mode], &[episode])
        .await
        .expect("settled");
    let states = store.season_states(season).await.expect("states");
    assert!(states[&mode].settled_episode_ids.contains(&episode));

    // A segment inserted directly, so the test does not depend on another port.
    let mut connection = db.acquire().await.expect("acquire");
    let mut segment = Sql::new(
        r#"INSERT INTO "FerrofinIntroSkipperSegments" ("ItemId", "Type", "Start", "End")
           VALUES (?, ?, ?, ?)"#,
    );
    segment
        .bind(Value::Text(episode.to_string()))
        .bind(Value::Integer(i64::from(mode.value())))
        .bind(Value::Real(0.0))
        .bind(Value::Real(10.0));
    connection.execute(&segment).await.expect("segment");
    drop(connection);

    store
        .reset_season(season, &[episode], &[mode])
        .await
        .expect("reset");
    assert_eq!(
        store.segments(episode).await.expect("segments"),
        Vec::new(),
        "the reset removed the episode's segments"
    );
    let states = store.season_states(season).await.expect("states");
    assert!(states[&mode].episode_ids.is_empty());

    // update_timestamp reads the item's rows and writes in one transaction.
    let inserted = store
        .update_timestamp(StoredSegment {
            item_id: episode,
            mode,
            start: 20.0,
            end: 30.0,
            is_user_provided: true,
            config_hash: String::new(),
        })
        .await
        .expect("update timestamp");
    assert!(inserted);
    let segments = store.segments(episode).await.expect("segments");
    assert_eq!(segments.len(), 1);
    assert!(segments[0].is_user_provided);

    // set_episode_ids overwrites the season state's list and hash.
    store
        .set_episode_ids(season, mode, &[episode], "hash")
        .await
        .expect("episode ids");
    let states = store.season_states(season).await.expect("states");
    assert!(states[&mode].episode_ids.contains(&episode));
    assert_eq!(states[&mode].config_hash, "hash");

    // remove_episode_ids drops one episode from the list.
    store
        .remove_episode_ids(Some(season), Some(mode), &[episode])
        .await
        .expect("remove ids");
    assert!(
        !store.season_states(season).await.expect("states")[&mode]
            .episode_ids
            .contains(&episode)
    );

    // forget_items drops it from every list.
    store
        .set_episode_ids(season, mode, &[episode], "hash")
        .await
        .expect("episode ids again");
    store.forget_items(&[episode]).await.expect("forget items");
    assert!(
        store.season_states(season).await.expect("states")[&mode]
            .episode_ids
            .is_empty()
    );

    // retain_seasons keeps the named season and drops every other one.
    store.retain_seasons(&[season]).await.expect("retain");
    assert!(
        store
            .season_states(season)
            .await
            .expect("states")
            .contains_key(&mode)
    );
    store
        .retain_seasons(&[uuid::Uuid::new_v4()])
        .await
        .expect("retain other");
    assert!(
        store
            .season_states(season)
            .await
            .expect("states")
            .is_empty()
    );

    // delete_items removes every segment of the item.
    store.delete_items(&[episode]).await.expect("delete items");
    assert_eq!(store.segments(episode).await.expect("segments"), Vec::new());

    // clean_stale_automatic removes an automatic segment of another config,
    // and prune_invalid a non-positive end.
    let mut connection = db.acquire().await.expect("acquire");
    for (config_hash, end) in [("old", 10.0), ("new", 0.0)] {
        let mut segment = Sql::new(
            r#"INSERT INTO "FerrofinIntroSkipperSegments"
               ("ItemId", "Type", "Start", "End", "IsUserProvided", "ConfigHash")
               VALUES (?, ?, ?, ?, 0, ?)"#,
        );
        segment
            .bind(Value::Text(episode.to_string()))
            .bind(Value::Integer(i64::from(mode.value())))
            .bind(Value::Real(0.0))
            .bind(Value::Real(end))
            .bind(Value::Text(config_hash.to_owned()));
        connection.execute(&segment).await.expect("segment");
    }
    drop(connection);

    let cleaned = store
        .clean_stale_automatic(&[episode], mode, "new")
        .await
        .expect("clean");
    assert_eq!(cleaned, 1);
    let pruned = store.prune_invalid().await.expect("prune");
    assert_eq!(pruned, 1);
    assert_eq!(store.segments(episode).await.expect("segments"), Vec::new());
}

/// The re-key of an item's Intro Skipper rows: both spellings move, the JSON
/// lists are rewritten without a duplicate, and exclusions follow.
#[allow(clippy::too_many_lines)] // one linear scenario over the store
async fn exercise_rekey(db: &Database) {
    use ferrofin_db::store::guid_to_db;

    use crate::intro_skipper_repository::move_item_rows;

    let from = uuid::Uuid::new_v4();
    let to = uuid::Uuid::new_v4();
    let holder = uuid::Uuid::new_v4();

    let mut connection = db.acquire_writer().await.expect("writer");
    for table in [
        "FerrofinIntroSkipperSegments",
        "FerrofinIntroSkipperDisabledEpisodes",
        "FerrofinIntroSkipperSeasonStates",
    ] {
        connection
            .execute(&Sql::new(format!("DELETE FROM \"{table}\"")))
            .await
            .expect("clear");
    }
    // One segment in each spelling of the moved id.
    for id in [from.to_string(), guid_to_db(from)] {
        let mut insert = Sql::new(
            r#"INSERT INTO "FerrofinIntroSkipperSegments" ("ItemId", "Type", "Start", "End")
               VALUES (?, 0, 0, 1)"#,
        );
        insert.bind(Value::Text(id));
        connection.execute(&insert).await.expect("segment");
    }
    // An exclusion on each side of the moved id.
    for (season, episode) in [
        (holder.to_string(), from.to_string()),
        (from.to_string(), holder.to_string()),
    ] {
        let mut insert = Sql::new(
            r#"INSERT INTO "FerrofinIntroSkipperDisabledEpisodes" ("SeasonId", "EpisodeId")
               VALUES (?, ?)"#,
        );
        insert.bind(Value::Text(season)).bind(Value::Text(episode));
        connection.execute(&insert).await.expect("exclusion");
    }
    // The moved id's own state, and a season whose list names both ids.
    let mut insert = Sql::new(
        r#"INSERT INTO "FerrofinIntroSkipperSeasonStates" ("SeasonId", "Type") VALUES (?, 0)"#,
    );
    insert.bind(Value::Text(from.to_string()));
    connection.execute(&insert).await.expect("state");
    let list = serde_json::to_string(&[to.to_string(), from.to_string()]).expect("json");
    let mut insert = Sql::new(
        r#"INSERT INTO "FerrofinIntroSkipperSeasonStates" ("SeasonId", "Type", "EpisodeIds")
           VALUES (?, 1, ?)"#,
    );
    insert
        .bind(Value::Text(holder.to_string()))
        .bind(Value::Text(list));
    connection.execute(&insert).await.expect("holder");
    drop(connection);

    let mut connection = db.acquire_writer().await.expect("writer");
    move_item_rows(&mut connection, from, to, true)
        .await
        .expect("move rows");

    let rows = connection
        .fetch_all(&Sql::new(
            r#"SELECT DISTINCT "ItemId" FROM "FerrofinIntroSkipperSegments""#,
        ))
        .await
        .expect("segments");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].text("ItemId"), Some(to.to_string().as_str()));

    let mut exclusions: Vec<(String, String)> = connection
        .fetch_all(&Sql::new(
            r#"SELECT "SeasonId", "EpisodeId" FROM "FerrofinIntroSkipperDisabledEpisodes""#,
        ))
        .await
        .expect("exclusions")
        .iter()
        .map(|row| {
            (
                row.text("SeasonId").unwrap_or_default().to_owned(),
                row.text("EpisodeId").unwrap_or_default().to_owned(),
            )
        })
        .collect();
    exclusions.sort();
    let mut expected = vec![
        (holder.to_string(), to.to_string()),
        (to.to_string(), holder.to_string()),
    ];
    expected.sort();
    assert_eq!(exclusions, expected);

    let states = connection
        .fetch_all(&Sql::new(
            r#"SELECT "SeasonId", "EpisodeIds" FROM "FerrofinIntroSkipperSeasonStates""#,
        ))
        .await
        .expect("states");
    assert!(
        states
            .iter()
            .any(|row| row.text("SeasonId") == Some(to.to_string().as_str())),
        "the moved state names the target"
    );
    let holder_row = states
        .iter()
        .find(|row| row.text("SeasonId") == Some(holder.to_string().as_str()))
        .expect("holder");
    let list: Vec<String> =
        serde_json::from_str(holder_row.text("EpisodeIds").expect("list")).expect("json");
    assert_eq!(list, vec![to.to_string()], "one entry, no duplicate");
}

/// A saved item row is written and read back on either backend.
async fn exercise_save_item(db: &Database) -> (Option<String>, Option<String>) {
    use ferrofin_db::entities::base_items::BaseItemEntity;
    use ferrofin_db::store::guid_to_db;
    use ferrofin_model::data::BaseItemKind;
    use ferrofin_traits::persistence::ItemPersistenceService as _;

    use crate::item_persistence_service::FerrofinItemPersistenceService;
    use crate::item_type_lookup::stored_type_name;

    let id = uuid::Uuid::from_u128(0xB000);
    let service = FerrofinItemPersistenceService::new(db.clone());
    let item = BaseItemEntity {
        id: guid_to_db(id),
        type_: stored_type_name(BaseItemKind::Movie)
            .unwrap_or_default()
            .to_owned(),
        name: Some("Saved Item".to_owned()),
        ..BaseItemEntity::default()
    };
    service.save_items(&[item]).await.expect("save");

    let mut connection = db.acquire().await.expect("acquire");
    let mut select = Sql::new(r#"SELECT "Name", "Type" FROM "BaseItems" WHERE "Id" = ?"#);
    select.bind(Value::Text(guid_to_db(id)));
    let rows = connection.fetch_all(&select).await.expect("read");
    assert_eq!(rows.len(), 1, "the row was saved");
    (
        rows[0].text("Name").map(str::to_owned),
        rows[0].text("Type").map(str::to_owned),
    )
}

#[tokio::test]
async fn save_item_upserts_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let expected = exercise_save_item(&sqlite).await;
    assert_eq!(expected.0.as_deref(), Some("Saved Item"));

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = exercise_save_item(&test.db).await;
    test.cleanup().await;
    assert_eq!(expected, actual);
}

/// The permissions in `Data` are imported once into the tables, on either
/// backend.
async fn exercise_import_playlist(db: &Database) -> (Option<String>, bool, i64) {
    use ferrofin_db::store::guid_to_db;
    use ferrofin_model::data::BaseItemKind;

    use crate::item_data::import_playlist_meta_if_missing_in;
    use crate::item_type_lookup::stored_type_name;

    let playlist = uuid::Uuid::from_u128(0xA000);
    let owner = uuid::Uuid::from_u128(0xA001);
    let shared = uuid::Uuid::from_u128(0xA002);
    let data = serde_json::json!({
        "OwnerUserId": owner.to_string(),
        "OpenAccess": true,
        "Shares": [{"UserId": shared.to_string(), "CanEdit": true}],
    })
    .to_string();

    let mut connection = db.acquire_writer().await.expect("writer");
    let mut clear = Sql::new(r#"DELETE FROM "BaseItems" WHERE "Id" = ?"#);
    clear.bind(Value::Text(guid_to_db(playlist)));
    connection.execute(&clear).await.expect("clear");
    let mut insert = Sql::new(
        r#"INSERT INTO "BaseItems"
           ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
            "IsSeries", "IsVirtualItem", "Type", "Data")
           VALUES (?, 0, 0, 0, 0, 0, 0, 0, ?, ?)"#,
    );
    insert
        .bind(Value::Text(guid_to_db(playlist)))
        .bind(Value::Text(
            stored_type_name(BaseItemKind::Playlist)
                .unwrap_or_default()
                .to_owned(),
        ))
        .bind(Value::Text(data));
    connection.execute(&insert).await.expect("playlist");
    import_playlist_meta_if_missing_in(&mut connection, playlist)
        .await
        .expect("import");
    // The row exists now, so a second import is a no-op.
    import_playlist_meta_if_missing_in(&mut connection, playlist)
        .await
        .expect("import again");

    let mut select = Sql::new(
        r#"SELECT "OwnerUserId", "OpenAccess" FROM "FerrofinPlaylists" WHERE "PlaylistId" = ?"#,
    );
    select.bind(Value::Text(guid_to_db(playlist)));
    let rows = connection.fetch_all(&select).await.expect("read");
    let owner = rows[0].text("OwnerUserId").map(str::to_owned);
    let open_access = rows[0]
        .integer("OpenAccess")
        .is_some_and(|value| value != 0);

    let mut count =
        Sql::new(r#"SELECT count(*) AS "N" FROM "FerrofinPlaylistShares" WHERE "PlaylistId" = ?"#);
    count.bind(Value::Text(guid_to_db(playlist)));
    let share_count = connection
        .fetch_all(&count)
        .await
        .expect("count")
        .first()
        .and_then(|row| row.integer("N"))
        .unwrap_or_default();
    (owner, open_access, share_count)
}

#[tokio::test]
async fn playlist_permissions_import_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let expected = exercise_import_playlist(&sqlite).await;
    assert!(expected.0.is_some(), "the owner was imported");
    assert!(expected.1, "open access was imported");
    assert_eq!(expected.2, 1, "one share, imported once");

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = exercise_import_playlist(&test.db).await;
    test.cleanup().await;
    assert_eq!(expected, actual);
}

/// The playlist's `Data` is re-derived from the permission tables, with the
/// shares in their given order on both backends.
async fn exercise_sync_playlist(db: &Database) -> serde_json::Value {
    use ferrofin_db::store::guid_to_db;
    use ferrofin_model::data::BaseItemKind;

    use crate::item_data::{add_listed_shares_in, json_guid, sync_container_data_in};
    use crate::item_type_lookup::stored_type_name;

    let playlist = uuid::Uuid::from_u128(0x9000);
    let first = uuid::Uuid::from_u128(0x9001);
    let last = uuid::Uuid::from_u128(0x9002);
    let mut connection = db.acquire_writer().await.expect("writer");
    let mut clear = Sql::new(r#"DELETE FROM "BaseItems" WHERE "Id" = ?"#);
    clear.bind(Value::Text(guid_to_db(playlist)));
    connection.execute(&clear).await.expect("clear");
    // The playlist row, holding a stale copy of the keys.
    let mut insert = Sql::new(
        r#"INSERT INTO "BaseItems"
           ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
            "IsSeries", "IsVirtualItem", "Type", "Data")
           VALUES (?, 0, 0, 0, 0, 0, 0, 0, ?, ?)"#,
    );
    insert
        .bind(Value::Text(guid_to_db(playlist)))
        .bind(Value::Text(
            stored_type_name(BaseItemKind::Playlist)
                .unwrap_or_default()
                .to_owned(),
        ))
        .bind(Value::Text(
            r#"{"Shares":[{"UserId":"stale","CanEdit":false}]}"#.to_owned(),
        ));
    connection.execute(&insert).await.expect("playlist");
    // Two shares, stored in the given order: `last` first, though its id sorts
    // after `first`'s.
    add_listed_shares_in(
        &mut connection,
        &guid_to_db(playlist),
        &[(last, true), (first, false)],
    )
    .await
    .expect("shares");
    drop(connection);

    let mut connection = db.acquire_writer().await.expect("writer");
    sync_container_data_in(&mut connection, playlist)
        .await
        .expect("sync");
    let mut select = Sql::new(r#"SELECT "Data" FROM "BaseItems" WHERE "Id" = ?"#);
    select.bind(Value::Text(guid_to_db(playlist)));
    let rows = connection.fetch_all(&select).await.expect("read");
    let data: serde_json::Value =
        serde_json::from_str(rows[0].text("Data").unwrap_or_default()).expect("json");
    let ids: Vec<&str> = data["Shares"]
        .as_array()
        .expect("shares")
        .iter()
        .map(|share| share["UserId"].as_str().unwrap_or_default())
        .collect();
    assert_eq!(
        ids,
        [json_guid(last), json_guid(first)],
        "the given order, not user-id order: {ids:?}"
    );
    data
}

#[tokio::test]
async fn playlist_data_syncs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let expected = exercise_sync_playlist(&sqlite).await;
    let shares = expected["Shares"].as_array().expect("shares");
    assert_eq!(shares.len(), 2, "both shares were synced");

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = exercise_sync_playlist(&test.db).await;
    test.cleanup().await;
    assert_eq!(expected, actual);
}

/// Provider ids are replaced wholesale, blanks dropped, on either backend.
async fn exercise_provider_ids(db: &Database) -> Vec<(String, String)> {
    use ferrofin_db::store::guid_to_db;

    use crate::item_persistence_service::write_provider_ids;

    let item = uuid::Uuid::from_u128(0x8000);
    let mut connection = db.acquire_writer().await.expect("writer");
    let mut clear = Sql::new(r#"DELETE FROM "BaseItems" WHERE "Id" = ?"#);
    clear.bind(Value::Text(guid_to_db(item)));
    connection.execute(&clear).await.expect("clear");
    let mut insert = Sql::new(
        r#"INSERT INTO "BaseItems"
           ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
            "IsSeries", "IsVirtualItem", "Type")
           VALUES (?, 0, 0, 0, 0, 0, 0, 0, 'Movie')"#,
    );
    insert.bind(Value::Text(guid_to_db(item)));
    connection.execute(&insert).await.expect("item");

    let ids = vec![
        ("Tmdb".to_owned(), "42".to_owned()),
        (" ".to_owned(), "x".to_owned()),
        ("Imdb".to_owned(), " ".to_owned()),
    ];
    write_provider_ids(&mut connection, item, &ids)
        .await
        .expect("first");
    // A second call replaces the first set.
    write_provider_ids(
        &mut connection,
        item,
        &[("Tmdb".to_owned(), "43".to_owned())],
    )
    .await
    .expect("second");

    let mut select = Sql::new(
        r#"SELECT "ProviderId", "ProviderValue" FROM "BaseItemProviders"
           WHERE "ItemId" = ? ORDER BY "ProviderId""#,
    );
    select.bind(Value::Text(guid_to_db(item)));
    connection
        .fetch_all(&select)
        .await
        .expect("read")
        .iter()
        .map(|row| {
            (
                row.text("ProviderId").unwrap_or_default().to_owned(),
                row.text("ProviderValue").unwrap_or_default().to_owned(),
            )
        })
        .collect()
}

#[tokio::test]
async fn write_provider_ids_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let expected = exercise_provider_ids(&sqlite).await;
    assert_eq!(expected, vec![("Tmdb".to_owned(), "43".to_owned())]);

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = exercise_provider_ids(&test.db).await;
    test.cleanup().await;
    assert_eq!(expected, actual);
}

/// A series' stored name is pushed onto the children that name it as their
/// series.
async fn exercise_push_name(db: &Database) {
    use ferrofin_db::entities::base_items::BaseItemEntity;
    use ferrofin_db::store::guid_to_db;
    use ferrofin_model::data::BaseItemKind;

    use crate::item_persistence_service::FerrofinItemPersistenceService;
    use crate::item_type_lookup::stored_type_name;

    let series = uuid::Uuid::from_u128(0x7000);
    let season = uuid::Uuid::from_u128(0x7001);
    let mut connection = db.acquire_writer().await.expect("writer");
    for id in [series, season] {
        let mut clear = Sql::new(r#"DELETE FROM "BaseItems" WHERE "Id" = ?"#);
        clear.bind(Value::Text(guid_to_db(id)));
        connection.execute(&clear).await.expect("clear");
    }
    // The series, then its season.
    for (id, kind, name, series_id) in [
        (series, BaseItemKind::Series, Some("Series Name"), None),
        (season, BaseItemKind::Season, Some("Season 1"), Some(series)),
    ] {
        let mut insert = Sql::new(
            r#"INSERT INTO "BaseItems"
               ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
                "IsSeries", "IsVirtualItem", "Type", "Name", "SeriesId")
               VALUES (?, 0, 0, 0, 0, 0, 0, 0, ?, ?, ?)"#,
        );
        insert.bind(Value::Text(guid_to_db(id))).bind(Value::Text(
            stored_type_name(kind).unwrap_or_default().to_owned(),
        ));
        match name {
            Some(name) => insert.bind(Value::Text(name.to_owned())),
            None => insert.bind_typed(Value::Null, "text"),
        };
        match series_id {
            Some(series) => insert.bind(Value::Text(guid_to_db(series))),
            None => insert.bind_typed(Value::Null, "text"),
        };
        connection.execute(&insert).await.expect("item");
    }
    drop(connection);

    let service = FerrofinItemPersistenceService::new(db.clone());
    let parent = BaseItemEntity {
        id: guid_to_db(series),
        name: Some("Series Name".to_owned()),
        type_: stored_type_name(BaseItemKind::Series)
            .unwrap_or_default()
            .to_owned(),
        ..BaseItemEntity::default()
    };
    service.push_name_to_children(&parent).await.expect("push");

    let mut connection = db.acquire().await.expect("acquire");
    let mut select = Sql::new(r#"SELECT "SeriesName" FROM "BaseItems" WHERE "Id" = ?"#);
    select.bind(Value::Text(guid_to_db(season)));
    let rows = connection.fetch_all(&select).await.expect("read");
    assert_eq!(rows[0].text("SeriesName"), Some("Series Name"));
}

#[tokio::test]
async fn push_name_to_children_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_push_name(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_push_name(&test.db).await;
    test.cleanup().await;
}

/// Two calls with the same value: the second insert is ignored, so both
/// return the first stored id, on either backend.
async fn exercise_item_value_ids(db: &Database) -> (String, String) {
    use crate::item_persistence_service::item_value_ids;

    let mut connection = db.acquire_writer().await.expect("writer");
    connection
        .execute(&Sql::new(r#"DELETE FROM "ItemValuesMap""#))
        .await
        .expect("clear map");
    connection
        .execute(&Sql::new(r#"DELETE FROM "ItemValues""#))
        .await
        .expect("clear values");
    let values = vec![(999_i32, "qa", "qa".to_owned())];
    let first = item_value_ids(&mut connection, &values)
        .await
        .expect("first");
    let second = item_value_ids(&mut connection, &values)
        .await
        .expect("second");
    assert_eq!(first.len(), 1);
    assert_eq!(first, second, "the second insert is ignored");
    let key = (999, "qa".to_owned());
    (first[&key].clone(), second[&key].clone())
}

#[tokio::test]
async fn item_value_ids_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let (first, second) = exercise_item_value_ids(&sqlite).await;
    assert_eq!(first, second);

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let (first, second) = exercise_item_value_ids(&test.db).await;
    test.cleanup().await;
    assert_eq!(first, second);
}

/// A user row with every column that has no default.
async fn seed_user(connection: &mut DbConnection, id: uuid::Uuid) {
    use ferrofin_db::store::guid_to_db;

    let mut insert = Sql::new(
        r#"INSERT INTO "Users"
           ("Id", "AuthenticationProviderId", "DisplayCollectionsView", "DisplayMissingEpisodes",
            "EnableAutoLogin", "EnableLocalPassword", "EnableNextEpisodeAutoPlay",
            "EnableUserPreferenceAccess", "HidePlayedInLatest", "InternalId",
            "InvalidLoginAttemptCount", "MaxActiveSessions", "MustUpdatePassword",
            "PasswordResetProviderId", "PlayDefaultAudioTrack", "RememberAudioSelections",
            "RememberSubtitleSelections", "RowVersion", "SubtitleMode", "SyncPlayAccess", "Username", "NormalizedUsername")
           VALUES (?, 'Default', 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 'Default', 0, 0, 0, 0, 0, 0, ?, ?)"#,
    );
    let username = format!("qa-{}", id.simple());
    insert
        .bind(Value::Text(guid_to_db(id)))
        .bind(Value::Text(username.clone()))
        .bind(Value::Text(username));
    connection.execute(&insert).await.expect("user");
}

/// Creates, lists and deletes an API key through the manager.
async fn exercise_api_keys(db: &Database) {
    use ferrofin_traits::security::ApiKeyManager as _;

    use crate::api_key_manager::FerrofinApiKeyManager;

    let manager = FerrofinApiKeyManager::new(db.clone());
    let mut connection = db.acquire_writer().await.expect("writer");
    connection
        .execute(&Sql::new(r#"DELETE FROM "ApiKeys""#))
        .await
        .expect("clear");
    drop(connection);

    manager.create_api_key("qa key").await.expect("create");
    let keys = manager.get_api_keys().await.expect("keys");
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0].app_name.as_deref(), Some("qa key"));
    let token = keys[0]
        .access_token
        .as_ref()
        .expect("token")
        .expose()
        .to_owned();
    manager.delete_api_key(&token).await.expect("delete");
    assert_eq!(manager.get_api_keys().await.expect("keys").len(), 0);
}

/// Saves, replaces and deletes an item's keyframe row.
async fn exercise_keyframes(db: &Database) {
    use ferrofin_db::entities::base_items::KeyframeDataEntity;
    use ferrofin_db::store::guid_to_db;
    use ferrofin_traits::persistence::KeyframeRepository as _;

    use crate::keyframe_repository::FerrofinKeyframeRepository;

    let item = uuid::Uuid::from_u128(0xF000);
    let stored = guid_to_db(item);
    let mut connection = db.acquire_writer().await.expect("writer");
    for table in ["KeyframeData", "BaseItems"] {
        let column = if table == "BaseItems" { "Id" } else { "ItemId" };
        let mut clear = Sql::new(format!("DELETE FROM \"{table}\" WHERE \"{column}\" = ?"));
        clear.bind(Value::Text(stored.clone()));
        connection.execute(&clear).await.expect("clear");
    }
    let mut insert = Sql::new(
        r#"INSERT INTO "BaseItems"
           ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
            "IsSeries", "IsVirtualItem", "Type")
           VALUES (?, 0, 0, 0, 0, 0, 0, 0, 'Movie')"#,
    );
    insert.bind(Value::Text(stored.clone()));
    connection.execute(&insert).await.expect("item");
    drop(connection);

    let repository = FerrofinKeyframeRepository::new(db.clone());
    let data = KeyframeDataEntity {
        item_id: stored.clone(),
        keyframe_ticks: Some("[0, 100]".to_owned()),
        total_duration: 1000,
    };
    repository
        .save_keyframe_data(item, &data)
        .await
        .expect("save");
    let read = repository.get_keyframe_data(item).await.expect("get");
    assert_eq!(read.len(), 1);
    assert_eq!(read[0].keyframe_ticks.as_deref(), Some("[0, 100]"));
    assert_eq!(read[0].total_duration, 1000);

    // A save replaces the row, NULL included.
    repository
        .save_keyframe_data(
            item,
            &KeyframeDataEntity {
                keyframe_ticks: None,
                total_duration: 2000,
                ..data
            },
        )
        .await
        .expect("save again");
    let read = repository.get_keyframe_data(item).await.expect("get");
    assert_eq!(read.len(), 1);
    assert_eq!(read[0].total_duration, 2000);
    assert_eq!(read[0].keyframe_ticks, None);

    repository.delete_keyframe_data(item).await.expect("delete");
    assert_eq!(
        repository.get_keyframe_data(item).await.expect("get").len(),
        0
    );
}

/// Saves, reads (alone, by index and in a batch) and deletes an item's
/// chapters.
async fn exercise_chapters(db: &Database) {
    use ferrofin_db::entities::base_items::ChapterEntity;
    use ferrofin_db::store::guid_to_db;
    use ferrofin_traits::persistence::ChapterRepository as _;

    use crate::chapter_repository::FerrofinChapterRepository;

    let item = uuid::Uuid::from_u128(0xF100);
    let stored = guid_to_db(item);
    let mut connection = db.acquire_writer().await.expect("writer");
    for table in ["Chapters", "BaseItems"] {
        let column = if table == "BaseItems" { "Id" } else { "ItemId" };
        let mut clear = Sql::new(format!("DELETE FROM \"{table}\" WHERE \"{column}\" = ?"));
        clear.bind(Value::Text(stored.clone()));
        connection.execute(&clear).await.expect("clear");
    }
    let mut insert = Sql::new(
        r#"INSERT INTO "BaseItems"
           ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
            "IsSeries", "IsVirtualItem", "Type")
           VALUES (?, 0, 0, 0, 0, 0, 0, 0, 'Movie')"#,
    );
    insert.bind(Value::Text(stored.clone()));
    connection.execute(&insert).await.expect("item");
    drop(connection);

    let repository = FerrofinChapterRepository::new(db.clone());
    let chapters = vec![
        ChapterEntity {
            item_id: stored.clone(),
            chapter_index: 0,
            image_date_modified: None,
            image_path: None,
            name: Some("One".to_owned()),
            start_position_ticks: 10,
        },
        ChapterEntity {
            item_id: stored.clone(),
            chapter_index: 1,
            image_date_modified: None,
            image_path: Some("/art.jpg".to_owned()),
            name: None,
            start_position_ticks: 5,
        },
    ];
    repository
        .save_chapters(item, &chapters)
        .await
        .expect("save");
    let read = repository.get_chapters(item).await.expect("get");
    assert_eq!(read.len(), 2);
    assert_eq!(read[0].start_position_ticks, 5, "ordered by start");
    assert_eq!(read[1].name.as_deref(), Some("One"));

    let one = repository
        .get_chapter(item, 0)
        .await
        .expect("one")
        .expect("some");
    assert_eq!(one.name.as_deref(), Some("One"));
    assert_eq!(one.image_path, None);

    let batch = repository
        .get_chapters_batch(&[item, uuid::Uuid::new_v4()])
        .await
        .expect("batch");
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[&item].len(), 2);

    repository.delete_chapters(item).await.expect("delete");
    assert_eq!(repository.get_chapters(item).await.expect("get").len(), 0);
}

/// The usernames of stored users, keyed by id, on either backend.
async fn exercise_usernames(db: &Database) -> std::collections::HashMap<String, String> {
    use ferrofin_db::store::guid_to_db;

    use crate::device_repository::DeviceRepository;

    let first = uuid::Uuid::from_u128(0xF200);
    let second = uuid::Uuid::from_u128(0xF201);
    let missing = guid_to_db(uuid::Uuid::from_u128(0xF2FF));
    let mut connection = db.acquire_writer().await.expect("writer");
    for id in [first, second] {
        let mut clear = Sql::new(r#"DELETE FROM "Users" WHERE "Id" = ?"#);
        clear.bind(Value::Text(guid_to_db(id)));
        connection.execute(&clear).await.expect("clear");
    }
    seed_user(&mut connection, first).await;
    seed_user(&mut connection, second).await;
    drop(connection);

    let ids = [guid_to_db(first), guid_to_db(second)];
    let mut refs: Vec<&str> = ids.iter().map(String::as_str).collect();
    refs.push(missing.as_str());
    DeviceRepository::new(db.clone())
        .usernames_for(&refs)
        .await
        .expect("usernames")
}

/// Children counted per parent id, on either backend.
async fn exercise_count_children(db: &Database) -> Vec<(String, i64)> {
    use ferrofin_db::store::guid_to_db;
    use ferrofin_model::data::BaseItemKind;

    use crate::item_type_lookup::stored_type_name;
    use crate::latest_tv_repository::count_children;

    let first = uuid::Uuid::from_u128(0xF300);
    let second = uuid::Uuid::from_u128(0xF301);
    let episode_type = stored_type_name(BaseItemKind::Episode)
        .unwrap_or_default()
        .to_owned();
    let mut connection = db.acquire_writer().await.expect("writer");
    for id in [first, second] {
        let mut clear = Sql::new(r#"DELETE FROM "BaseItems" WHERE "SeasonId" = ?"#);
        clear.bind(Value::Text(guid_to_db(id)));
        connection.execute(&clear).await.expect("clear");
    }
    for (item, season) in [
        (uuid::Uuid::from_u128(0xF310), first),
        (uuid::Uuid::from_u128(0xF311), first),
        (uuid::Uuid::from_u128(0xF312), second),
    ] {
        let mut insert = Sql::new(
            r#"INSERT INTO "BaseItems"
               ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
                "IsSeries", "IsVirtualItem", "Type", "SeasonId")
               VALUES (?, 0, 0, 0, 0, 0, 0, 0, ?, ?)"#,
        );
        insert
            .bind(Value::Text(guid_to_db(item)))
            .bind(Value::Text(episode_type.clone()))
            .bind(Value::Text(guid_to_db(season)));
        connection.execute(&insert).await.expect("item");
    }
    drop(connection);

    let counts = count_children(
        db,
        "SeasonId",
        BaseItemKind::Episode,
        &[first, second, uuid::Uuid::from_u128(0xF302)],
    )
    .await
    .expect("counts");
    let mut rows: Vec<(String, i64)> = counts
        .into_iter()
        .map(|(id, count)| (id.to_string(), count))
        .collect();
    rows.sort();
    rows
}

/// An item carrying a tag is filtered out by an inherited-tag exclusion;
/// the untagged one stays.
async fn exercise_allowed_ids(db: &Database) -> Vec<String> {
    use ferrofin_db::enums::ItemValueType;
    use ferrofin_db::store::guid_to_db;
    use ferrofin_traits::options::InternalItemsQuery;

    use crate::latest_tv_repository::allowed_ids;

    let allowed_item = uuid::Uuid::from_u128(0xF400);
    let tagged_item = uuid::Uuid::from_u128(0xF401);
    let mut connection = db.acquire_writer().await.expect("writer");
    connection
        .execute(&Sql::new(r#"DELETE FROM "ItemValuesMap""#))
        .await
        .expect("clear map");
    connection
        .execute(&Sql::new(r#"DELETE FROM "ItemValues""#))
        .await
        .expect("clear values");
    for id in [allowed_item, tagged_item] {
        let mut clear = Sql::new(r#"DELETE FROM "BaseItems" WHERE "Id" = ?"#);
        clear.bind(Value::Text(guid_to_db(id)));
        connection.execute(&clear).await.expect("clear item");
        let mut insert = Sql::new(
            r#"INSERT INTO "BaseItems"
               ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
                "IsSeries", "IsVirtualItem", "Type")
               VALUES (?, 0, 0, 0, 0, 0, 0, 0, 'Movie')"#,
        );
        insert.bind(Value::Text(guid_to_db(id)));
        connection.execute(&insert).await.expect("item");
    }
    let item_value = uuid::Uuid::new_v4();
    let mut insert = Sql::new(
        r#"INSERT INTO "ItemValues" ("ItemValueId", "CleanValue", "Type", "Value")
           VALUES (?, ?, ?, 'Tag')"#,
    );
    insert
        .bind(Value::Text(guid_to_db(item_value)))
        .bind(Value::Text(crate::text_util::get_clean_value("Tag")))
        .bind(Value::Integer(i64::from(i32::from(ItemValueType::Tags))));
    connection.execute(&insert).await.expect("value");
    let mut insert =
        Sql::new(r#"INSERT INTO "ItemValuesMap" ("ItemValueId", "ItemId") VALUES (?, ?)"#);
    insert
        .bind(Value::Text(guid_to_db(item_value)))
        .bind(Value::Text(guid_to_db(tagged_item)));
    connection.execute(&insert).await.expect("map");
    drop(connection);

    let filter = InternalItemsQuery {
        exclude_inherited_tags: vec!["Tag".to_owned()],
        ..InternalItemsQuery::default()
    };
    let mut ids: Vec<String> = allowed_ids(db, &filter, &[allowed_item, tagged_item])
        .await
        .expect("allowed")
        .iter()
        .map(ToString::to_string)
        .collect();
    ids.sort();
    ids
}

#[tokio::test]
async fn allowed_ids_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let expected = exercise_allowed_ids(&sqlite).await;
    assert_eq!(expected, vec![uuid::Uuid::from_u128(0xF400).to_string()]);

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = exercise_allowed_ids(&test.db).await;
    test.cleanup().await;
    assert_eq!(expected, actual);
}

/// The item-count aggregates that used to emit SQLite-only constructs
/// (`CROSS JOIN … ON`, `json_each`, `+text` pins) into neutral `Sql`:
/// the played/total batch and its whole-server arm, the child/linked
/// counts, the per-item played/total (through `append_predicates`), and
/// the person counts under a library scope (`+TopParentId`). Seeded rows,
/// identical results on either backend.
#[allow(clippy::too_many_lines, clippy::type_complexity)]
async fn exercise_item_counts(
    db: &Database,
) -> (
    Vec<(String, i64, i64)>,
    (i64, i64),
    Vec<(String, i64)>,
    Vec<(String, i64)>,
    Vec<(String, i64)>,
    (i64, i64),
    i32,
    Vec<(String, i64, i64)>,
    Vec<(String, i32)>,
    Vec<(String, i32)>,
    Vec<(String, i32)>,
    Option<(i32, i32)>,
) {
    use ferrofin_db::store::guid_to_db;
    use ferrofin_model::data::BaseItemKind;
    use ferrofin_traits::options::InternalItemsQuery;
    use ferrofin_traits::persistence::{ItemCountService as _, NameItemRow};

    use crate::aggregate_folder::RootFolderIds;
    use crate::item_count_service::{
        ChildOf, FerrofinItemCountService, WHOLE_SERVER_TOTAL_COUNT_SQL, child_count_sql,
        folder_leaf_count_sql, folder_played_count_query_sql, linked_count_sql,
        whole_server_played_count_sql,
    };

    let user_id = uuid::Uuid::from_u128(0xF500);
    let aggregate = uuid::Uuid::from_u128(0xF501);
    let user_root = uuid::Uuid::from_u128(0xF502);
    let library = uuid::Uuid::from_u128(0xF503);
    let series = uuid::Uuid::from_u128(0xF510);
    let box_set = uuid::Uuid::from_u128(0xF511);
    let season = uuid::Uuid::from_u128(0xF512);
    let leaf_played = uuid::Uuid::from_u128(0xF520);
    let leaf_unplayed = uuid::Uuid::from_u128(0xF521);
    let episode = uuid::Uuid::from_u128(0xF522);
    let person_item = uuid::Uuid::from_u128(0xF530);

    let mut connection = db.acquire_writer().await.expect("writer");
    // Clear leftovers from an earlier run in this database, in FK-safe order.
    for table in [
        ("UserData", "UserId"),
        ("LinkedChildren", "ParentId"),
        ("AncestorIds", "ParentItemId"),
        ("PeopleBaseItemMap", "ItemId"),
    ] {
        let mut clear = Sql::new(format!(
            r#"DELETE FROM "{}" WHERE "{}" IN (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"#,
            table.0, table.1
        ));
        for id in [
            user_id,
            library,
            series,
            box_set,
            season,
            leaf_played,
            leaf_unplayed,
            episode,
            aggregate,
            user_root,
            person_item,
        ] {
            clear.bind(Value::Text(guid_to_db(id)));
        }
        connection.execute(&clear).await.expect("clear");
    }
    seed_user(&mut connection, user_id).await;
    // EnableAllFolders, so `query_restrictions::resolve` (through
    // `Database::user_policy`) leaves the service-level counts unrestricted.
    let mut clear_perm = Sql::new(r#"DELETE FROM "Permissions" WHERE "UserId" = ?"#);
    clear_perm.bind(Value::Text(guid_to_db(user_id)));
    connection
        .execute(&clear_perm)
        .await
        .expect("clear permissions");
    let mut perm = Sql::new(
        r#"INSERT INTO "Permissions" ("Id", "Kind", "RowVersion", "UserId", "Value")
           VALUES (?, ?, 0, ?, 1)"#,
    );
    perm.bind(Value::Integer(0xF569))
        .bind(Value::Integer(i64::from(i32::from(
            ferrofin_db::enums::PermissionKind::EnableAllFolders,
        ))))
        .bind(Value::Text(guid_to_db(user_id)));
    connection.execute(&perm).await.expect("permission");

    // (id, type, is_folder, parent, season, top_parent)
    let items: [(
        uuid::Uuid,
        &str,
        i64,
        Option<uuid::Uuid>,
        Option<uuid::Uuid>,
        Option<uuid::Uuid>,
    ); 11] = [
        (aggregate, "AggregateFolder", 1, None, None, None),
        (user_root, "UserRootFolder", 1, None, None, None),
        (library, "CollectionFolder", 1, Some(user_root), None, None),
        (series, "Series", 1, Some(library), None, Some(library)),
        (box_set, "BoxSet", 1, Some(library), None, Some(library)),
        (season, "Season", 1, Some(series), None, Some(library)),
        (leaf_played, "Movie", 0, Some(series), None, Some(library)),
        (leaf_unplayed, "Movie", 0, Some(series), None, Some(library)),
        (
            episode,
            "Episode",
            0,
            Some(series),
            Some(season),
            Some(library),
        ),
        (person_item, "Person", 0, None, None, None),
        (
            uuid::Uuid::from_u128(0xF531),
            "Movie",
            0,
            Some(series),
            None,
            Some(library),
        ),
    ];
    for (id, kind, is_folder, parent, season_id, top_parent) in items {
        // The counted kinds compare against stored (fully-qualified) names.
        let kind = match kind {
            "Movie" => {
                crate::item_type_lookup::stored_type_name(BaseItemKind::Movie).unwrap_or("Movie")
            }
            "Episode" => crate::item_type_lookup::stored_type_name(BaseItemKind::Episode)
                .unwrap_or("Episode"),
            other => other,
        };
        let mut insert = Sql::new(
            r#"INSERT INTO "BaseItems"
               ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
                "IsSeries", "IsVirtualItem", "Type", "ParentId", "SeasonId", "TopParentId")
               VALUES (?, ?, 0, 0, 0, 0, 0, 0, ?, ?, ?, ?)"#,
        );
        insert
            .bind(Value::Text(guid_to_db(id)))
            .bind(Value::Integer(is_folder))
            .bind(Value::Text(kind.to_owned()));
        for column in [parent, season_id, top_parent] {
            match column {
                Some(v) => {
                    insert.bind(Value::Text(guid_to_db(v)));
                }
                None => {
                    insert.bind_typed(Value::Null, "text");
                }
            }
        }
        connection.execute(&insert).await.expect("item");
    }
    // Closures: every leaf under the series, its library and the aggregate.
    for leaf in [leaf_played, leaf_unplayed, episode] {
        for ancestor in [series, library, aggregate] {
            let mut edge =
                Sql::new(r#"INSERT INTO "AncestorIds" ("ItemId", "ParentItemId") VALUES (?, ?)"#);
            edge.bind(Value::Text(guid_to_db(leaf)))
                .bind(Value::Text(guid_to_db(ancestor)));
            connection.execute(&edge).await.expect("ancestor");
        }
    }
    // The box set links the unplayed leaf.
    let mut link = Sql::new(
        r#"INSERT INTO "LinkedChildren" ("ParentId", "ChildId", "ChildType", "SortOrder")
           VALUES (?, ?, 1, 0)"#,
    );
    link.bind(Value::Text(guid_to_db(box_set)))
        .bind(Value::Text(guid_to_db(leaf_unplayed)));
    connection.execute(&link).await.expect("link");
    // Played state: the first leaf played, the second not.
    for (leaf, played) in [(leaf_played, 1), (leaf_unplayed, 0)] {
        let mut data = Sql::new(
            r#"INSERT INTO "UserData"
               ("ItemId", "UserId", "CustomDataKey", "IsFavorite", "PlayCount",
                "PlaybackPositionTicks", "Played", "LastPlayedDate")
               VALUES (?, ?, ?, 0, 0, 0, ?, '2024-01-01 00:00:00')"#,
        );
        data.bind(Value::Text(guid_to_db(leaf)))
            .bind(Value::Text(guid_to_db(user_id)))
            .bind(Value::Text(leaf.to_string()))
            .bind(Value::Integer(played));
        connection.execute(&data).await.expect("user data");
    }
    // One credit for the person-count leg.
    let people_id = uuid::Uuid::from_u128(0xF540);
    let mut person = Sql::new(
        r#"INSERT INTO "Peoples" ("Id", "Name", "PersonType") VALUES (?, 'QA Person', ?)"#,
    );
    person
        .bind(Value::Text(guid_to_db(people_id)))
        .bind(Value::Integer(0));
    connection.execute(&person).await.expect("person");
    let mut credit = Sql::new(
        r#"INSERT INTO "PeopleBaseItemMap" ("ItemId", "PeopleId", "Role", "ListOrder", "SortOrder")
           VALUES (?, ?, '', 0, 0)"#,
    );
    credit
        .bind(Value::Text(guid_to_db(leaf_played)))
        .bind(Value::Text(guid_to_db(people_id)));
    connection.execute(&credit).await.expect("credit");
    drop(connection);

    let service = FerrofinItemCountService::new(db.clone()).with_root_ids(RootFolderIds {
        user_root,
        aggregate,
    });

    // The batch/whole/linked/child builders, executed as the service
    // executes them (neutral `Sql` on a `DbExec` connection). The
    // service-level entry points are exercised separately below.
    let dialect = db.dialect();
    let page =
        serde_json::to_string(&[guid_to_db(series), guid_to_db(box_set)]).expect("page json");
    let mut connection = db.acquire().await.expect("acquire");
    let mut total_sql = Sql::new(folder_leaf_count_sql(dialect));
    total_sql.bind(Value::Text(page.clone()));
    let totals: Vec<(String, i64)> = connection
        .fetch_all(&total_sql)
        .await
        .expect("folder leaf total")
        .iter()
        .filter_map(|row| match (row.at(0), row.at(1)) {
            (Some(Value::Text(id)), Some(Value::Integer(count))) => Some((id.clone(), *count)),
            _ => None,
        })
        .collect();
    let played_sql =
        folder_played_count_query_sql(&page, &guid_to_db(user_id), dialect).expect("played arm");
    let played_by_parent: std::collections::HashMap<String, i64> = connection
        .fetch_all(&played_sql)
        .await
        .expect("folder leaf played")
        .iter()
        .filter_map(|row| match (row.at(0), row.at(1)) {
            (Some(Value::Text(id)), Some(Value::Integer(count))) => Some((id.clone(), *count)),
            _ => None,
        })
        .collect();
    drop(connection);
    let mut batch_rows: Vec<(String, i64, i64)> = totals
        .iter()
        .map(|(id, total)| {
            (
                id.clone(),
                played_by_parent.get(id).copied().unwrap_or_default(),
                *total,
            )
        })
        .collect();
    batch_rows.sort();

    let fetch_pairs = |sql: Sql| async move {
        let mut connection = db.acquire().await.expect("acquire");
        let rows = connection.fetch_all(&sql).await.expect("count rows");
        rows.iter()
            .filter_map(|row| match (row.at(0), row.at(1)) {
                (Some(Value::Text(id)), Some(Value::Integer(count))) => Some((id.clone(), *count)),
                _ => None,
            })
            .collect::<Vec<(String, i64)>>()
    };
    let mut linked_sql = Sql::new(linked_count_sql(2, false, dialect));
    for parent in [box_set, series] {
        linked_sql.bind(Value::Text(guid_to_db(parent)));
    }
    let mut linked_rows = fetch_pairs(linked_sql).await;
    linked_rows.sort();

    let mut parent_sql = Sql::new(child_count_sql(ChildOf::Parent, 2, false, false, dialect));
    for parent in [series, season] {
        parent_sql.bind(Value::Text(guid_to_db(parent)));
    }
    let mut parent_rows = fetch_pairs(parent_sql).await;
    parent_rows.sort();

    let mut season_sql = Sql::new(child_count_sql(ChildOf::Season, 2, false, false, dialect));
    for parent in [season, series] {
        season_sql.bind(Value::Text(guid_to_db(parent)));
    }
    let mut season_rows = fetch_pairs(season_sql).await;
    season_rows.sort();

    let mut whole_played = Sql::new(whole_server_played_count_sql(dialect));
    for bind in [aggregate, user_root, user_id, user_id] {
        whole_played.bind(Value::Text(guid_to_db(bind)));
    }
    let mut whole_total = Sql::new(WHOLE_SERVER_TOTAL_COUNT_SQL);
    for bind in [aggregate, user_root] {
        whole_total.bind(Value::Text(guid_to_db(bind)));
    }
    let mut connection = db.acquire().await.expect("acquire");
    let whole_played_count = connection
        .fetch_all(&whole_played)
        .await
        .expect("whole played")
        .first()
        .and_then(|row| match row.at(0) {
            Some(Value::Integer(count)) => Some(*count),
            _ => None,
        })
        .unwrap_or_default();
    let whole_total_count = connection
        .fetch_all(&whole_total)
        .await
        .expect("whole total")
        .first()
        .and_then(|row| match row.at(0) {
            Some(Value::Integer(count)) => Some(*count),
            _ => None,
        })
        .unwrap_or_default();
    drop(connection);

    // The `+Type` pin site: `append_predicates` over a neutral `Sql` with
    // an `Ids` list, as `build_leaf_played_and_total_query_into` runs it.
    let mut typed_sql = Sql::new(
        r#"SELECT COUNT(*) FROM "BaseItems" AS bi WHERE bi."Id" <> '00000000-0000-0000-0000-000000000000'"#,
    );
    let typed_filter = InternalItemsQuery {
        item_ids: vec![leaf_played, leaf_unplayed],
        include_item_types: vec![BaseItemKind::Movie],
        ..InternalItemsQuery::default()
    };
    crate::translate_query::append_predicates(&mut typed_sql, &typed_filter);
    let mut connection = db.acquire().await.expect("acquire");
    let typed_count = connection
        .fetch_all(&typed_sql)
        .await
        .expect("typed count")
        .first()
        .and_then(|row| match row.at(0) {
            Some(Value::Integer(count)) => Some(*count),
            _ => None,
        })
        .unwrap_or_default();
    drop(connection);
    let per_item = (typed_count, typed_count);

    let scoped = InternalItemsQuery {
        top_parent_ids: vec![library],
        ..InternalItemsQuery::default()
    };
    let person_counts = service
        .get_item_counts_for_name_items(
            BaseItemKind::Person,
            &[NameItemRow {
                id: person_item,
                name: Some("QA Person"),
                clean_name: None,
            }],
            &[BaseItemKind::Movie],
            &scoped,
        )
        .await
        .expect("person counts");
    let credited = person_counts
        .get(&person_item)
        .map_or(0, |counts| counts.movie_count);

    // The service-level entry points themselves (not just their SQL
    // builders): these resolve the user's preferences through
    // `Database::user_policy` and, for the per-item count, the descendant
    // roots through `resolve_descendant_query`.
    let user = crate::item_repository::query_user(db, user_id)
        .await
        .expect("query user")
        .expect("seeded user");
    let mut service_batch: Vec<(String, i64, i64)> = service
        .get_played_and_total_count_batch(&[series, box_set, aggregate], &user)
        .await
        .expect("service played/total batch")
        .into_iter()
        .map(|(id, counts)| {
            (
                guid_to_db(id),
                i64::from(counts.played),
                i64::from(counts.total),
            )
        })
        .collect();
    service_batch.sort();
    let sorted_counts = |map: std::collections::HashMap<uuid::Uuid, i32>| {
        let mut rows: Vec<(String, i32)> = map
            .into_iter()
            .map(|(id, count)| (guid_to_db(id), count))
            .collect();
        rows.sort();
        rows
    };
    let service_child_user = sorted_counts(
        service
            .get_child_count_batch(&[series, season, box_set], Some(user_id))
            .await
            .expect("service child counts (user)"),
    );
    let service_child_none = sorted_counts(
        service
            .get_child_count_batch(&[series, season, box_set], None)
            .await
            .expect("service child counts (no user)"),
    );
    let service_linked = sorted_counts(
        service
            .get_linked_children_count_batch(&[box_set, series])
            .await
            .expect("service linked counts"),
    );
    let user_filter = InternalItemsQuery {
        recursive: true,
        user: Some(std::sync::Arc::new(user)),
        ..InternalItemsQuery::default()
    };
    // The per-item entry reaches the linked descendant set in
    // `translate_query.rs`, whose JSON expansion follows the sink's
    // dialect: `json_each` on SQLite, `jsonb_array_elements_text` on
    // PostgreSQL.
    let per_item_counts = service
        .get_played_and_total_count(&user_filter, series)
        .await
        .expect("service per-item played/total");
    let per_item_service = Some((per_item_counts.played, per_item_counts.total));

    (
        batch_rows,
        (whole_played_count, whole_total_count),
        linked_rows,
        parent_rows,
        season_rows,
        per_item,
        credited,
        service_batch,
        service_child_user,
        service_child_none,
        service_linked,
        per_item_service,
    )
}

#[tokio::test]
async fn item_counts_run_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let expected = exercise_item_counts(&sqlite).await;
    // The batch: the series' three leaves (one played) and the box set's
    // one linked leaf; the whole server counts the same three in its roots.
    assert_eq!(expected.0.len(), 2, "batch rows: {:?}", expected.0);
    assert!(
        expected
            .0
            .iter()
            .any(|(_, played, total)| *played == 1 && *total == 3),
        "one series row played 1 of 3: {:?}",
        expected.0
    );
    assert_eq!(expected.1, (1, 3), "whole-server played/total");
    assert_eq!(expected.2.len(), 1, "linked rows: {:?}", expected.2);
    assert_eq!(expected.3.len(), 1, "parent-arm rows: {:?}", expected.3);
    assert_eq!(expected.4.len(), 1, "season-arm rows: {:?}", expected.4);
    assert_eq!(expected.5, (2, 2), "typed ids count: {:?}", expected.5);
    assert_eq!(expected.6, 1, "one credited movie in the library scope");
    // The service batch: series 1 of 3 played, box set's linked leaf 0 of 1,
    // and the aggregate's whole-server pair.
    assert_eq!(expected.7.len(), 3, "service batch rows: {:?}", expected.7);
    assert!(
        expected
            .7
            .iter()
            .any(|(_, played, total)| *played == 1 && *total == 3),
        "service batch series row: {:?}",
        expected.7
    );
    assert_eq!(
        expected.8, expected.9,
        "child counts agree with/without user"
    );
    assert_eq!(expected.11, Some((1, 3)), "per-item series played/total");

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = exercise_item_counts(&test.db).await;
    test.cleanup().await;
    // Every field must match the SQLite leg exactly.
    assert_eq!(expected.0, actual.0, "batch builder rows");
    assert_eq!(expected.1, actual.1, "whole-server played/total");
    assert_eq!(expected.2, actual.2, "linked rows");
    assert_eq!(expected.3, actual.3, "parent-arm rows");
    assert_eq!(expected.4, actual.4, "season-arm rows");
    assert_eq!(expected.5, actual.5, "typed ids count");
    assert_eq!(expected.6, actual.6, "credited movie");
    assert_eq!(expected.7, actual.7, "service batch rows");
    assert_eq!(expected.8, actual.8, "service child counts (user)");
    assert_eq!(expected.9, actual.9, "service child counts (no user)");
    assert_eq!(expected.10, actual.10, "service linked counts");
    assert_eq!(actual.11, Some((1, 3)), "per-item series played/total");
}

#[tokio::test]
async fn count_children_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let expected = exercise_count_children(&sqlite).await;
    assert_eq!(expected.len(), 2);
    assert_eq!(expected[0].1, 2);
    assert_eq!(expected[1].1, 1);

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = exercise_count_children(&test.db).await;
    test.cleanup().await;
    assert_eq!(expected, actual);
}

#[tokio::test]
async fn device_usernames_run_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let expected = exercise_usernames(&sqlite).await;
    assert_eq!(expected.len(), 2, "a missing id is absent");

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = exercise_usernames(&test.db).await;
    test.cleanup().await;
    assert_eq!(expected, actual);
}

#[tokio::test]
async fn chapters_run_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_chapters(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_chapters(&test.db).await;
    test.cleanup().await;
}

#[tokio::test]
async fn keyframes_run_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_keyframes(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_keyframes(&test.db).await;
    test.cleanup().await;
}

#[tokio::test]
async fn api_keys_run_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_api_keys(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_api_keys(&test.db).await;
    test.cleanup().await;
}

/// `ferrofin_lower_invariant` agrees on ASCII between SQLite's .NET-invariant
/// fold and PostgreSQL's `lower()`. A non-ASCII case is printed, not asserted:
/// it is the documented divergence.
#[tokio::test]
async fn lower_invariant_agrees_on_ascii_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let postgres = test.db.postgres_pool().expect("pool").clone();
    for text in ["AbC", "Mixed Case 123", "already-lower", "WITH_SYMBOLS!?"] {
        let from_sqlite: String = sqlx::query_scalar("SELECT ferrofin_lower_invariant(?)")
            .bind(text)
            .fetch_one(sqlite.pool())
            .await
            .expect("sqlite function");
        let from_postgres: String = sqlx::query_scalar("SELECT ferrofin_lower_invariant($1)")
            .bind(text)
            .fetch_one(&postgres)
            .await
            .expect("postgres function");
        assert_eq!(from_sqlite, from_postgres, "{text}");
    }
    for text in ["É", "İ"] {
        let from_sqlite: String = sqlx::query_scalar("SELECT ferrofin_lower_invariant(?)")
            .bind(text)
            .fetch_one(sqlite.pool())
            .await
            .expect("sqlite function");
        let from_postgres: String = sqlx::query_scalar("SELECT ferrofin_lower_invariant($1)")
            .bind(text)
            .fetch_one(&postgres)
            .await
            .expect("postgres function");
        eprintln!("divergence {text}: sqlite={from_sqlite:?} postgres={from_postgres:?}");
    }
    test.cleanup().await;
}

#[tokio::test]
async fn adoption_state_round_trips_on_both_backends() {
    async fn exercise(db: &Database) {
        assert_eq!(db.adoption_state().await.expect("state"), None);
        assert!(
            !db.jellyfin_migration_applied("nope")
                .await
                .expect("applied")
        );
        db.record_adoption("10.11.8").await.expect("record");
        let state = db.adoption_state().await.expect("state").expect("some");
        assert_eq!(state.generation, "10.11.8");
        assert!(!state.membership_import_done);
    }

    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise(&test.db).await;
    test.cleanup().await;
}

#[tokio::test]
async fn base_item_hydration_runs_on_both_backends() {
    async fn exercise(db: &Database) -> ferrofin_db::entities::base_items::BaseItemEntity {
        use ferrofin_db::entities::base_items::BaseItemEntity;
        use ferrofin_db::store::guid_to_db;

        let id = uuid::Uuid::from_u128(0xC000);
        let mut connection = db.acquire_writer().await.expect("writer");
        let mut clear = Sql::new(r#"DELETE FROM "BaseItems" WHERE "Id" = ?"#);
        clear.bind(Value::Text(guid_to_db(id)));
        connection.execute(&clear).await.expect("clear");
        let mut insert = Sql::new(
            r#"INSERT INTO "BaseItems"
               ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
                "IsSeries", "IsVirtualItem", "Type", "Name", "DateCreated",
                "CommunityRating", "Genres", "ChannelId")
               VALUES (?, 1, 0, 0, 0, 0, 0, 0, 'Movie', 'Hydrated',
                       '2024-01-02 03:04:05.6', 8.5, 'Genre',
                       '00000000-0000-0000-0000-000000000000')"#,
        );
        insert.bind(Value::Text(guid_to_db(id)));
        connection.execute(&insert).await.expect("item");
        let mut select = Sql::new(r#"SELECT * FROM "BaseItems" WHERE "Id" = ?"#);
        select.bind(Value::Text(guid_to_db(id)));
        let rows = connection.fetch_all(&select).await.expect("read");
        BaseItemEntity::from_db_row(&rows[0])
    }

    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let from_sqlite = exercise(&sqlite).await;
    assert_eq!(from_sqlite.name.as_deref(), Some("Hydrated"));
    assert!(from_sqlite.is_folder);
    assert_eq!(from_sqlite.channel_id, None, "the nil guid reads as None");
    assert_eq!(from_sqlite.genres.as_deref(), Some("Genre"));
    assert!(from_sqlite.date_created.is_some());

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let from_postgres = exercise(&test.db).await;
    test.cleanup().await;
    assert_eq!(
        from_sqlite, from_postgres,
        "the same entity from either backend"
    );
}

#[tokio::test]
async fn meta_round_trips_on_both_backends() {
    async fn exercise(db: &Database) {
        db.meta_set("qa-meta", "1").await.expect("set");
        db.meta_set("qa-meta", "2").await.expect("replace");
        assert_eq!(
            db.meta_get("qa-meta").await.expect("get"),
            Some("2".to_owned())
        );
        assert_eq!(db.meta_get("qa-absent").await.expect("get"), None);
    }

    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise(&test.db).await;
    test.cleanup().await;
}

/// The deleted-rows note is read, extended and rewritten, on either backend.
async fn exercise_deleted_rows(db: &Database) -> Vec<String> {
    use crate::adoption_repairs::{DeletedRow, note_deleted_rows};

    let mut connection = db.acquire_writer().await.expect("writer");
    connection
        .execute(&Sql::new(
            r#"DELETE FROM "FerrofinMeta" WHERE "Key" = 'repair_deleted_rows_v1'"#,
        ))
        .await
        .expect("clear");
    note_deleted_rows(
        &mut connection,
        vec![DeletedRow::new(
            "a".to_owned(),
            Some("/a".to_owned()),
            false,
            None,
        )],
    )
    .await
    .expect("first");
    note_deleted_rows(
        &mut connection,
        vec![DeletedRow::new("b".to_owned(), None, true, None)],
    )
    .await
    .expect("second");
    let rows = connection
        .fetch_all(&Sql::new(
            r#"SELECT "Value" FROM "FerrofinMeta" WHERE "Key" = 'repair_deleted_rows_v1'"#,
        ))
        .await
        .expect("read");
    let value: serde_json::Value =
        serde_json::from_str(rows[0].text("Value").unwrap_or_default()).expect("json");
    value
        .as_array()
        .expect("array")
        .iter()
        .map(|row| row["Id"].as_str().unwrap_or_default().to_owned())
        .collect()
}

#[tokio::test]
async fn note_deleted_rows_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let expected = exercise_deleted_rows(&sqlite).await;
    assert_eq!(
        expected,
        vec!["a", "b"],
        "the note is extended, not replaced"
    );

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = exercise_deleted_rows(&test.db).await;
    test.cleanup().await;
    assert_eq!(expected, actual);
}

/// A fold through the public re-key: two stored rows for one item end as one.
async fn exercise_rekey_fold(db: &Database) -> Vec<String> {
    use ferrofin_db::store::guid_to_db;
    use ferrofin_model::data::BaseItemKind;
    use ferrofin_traits::persistence::{ItemPersistenceService as _, ItemRekey};

    use crate::item_persistence_service::FerrofinItemPersistenceService;
    use crate::item_type_lookup::stored_type_name;

    let from = uuid::Uuid::from_u128(0xE000);
    let to = uuid::Uuid::from_u128(0xE001);
    let type_name = stored_type_name(BaseItemKind::Movie)
        .unwrap_or_default()
        .to_owned();
    let mut connection = db.acquire_writer().await.expect("writer");
    for id in [from, to] {
        let mut clear = Sql::new(r#"DELETE FROM "BaseItems" WHERE "Id" = ?"#);
        clear.bind(Value::Text(guid_to_db(id)));
        connection.execute(&clear).await.expect("clear");
        let mut insert = Sql::new(
            r#"INSERT INTO "BaseItems"
               ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
                "IsSeries", "IsVirtualItem", "Type", "Name")
               VALUES (?, 0, 0, 0, 0, 0, 0, 0, ?, ?)"#,
        );
        insert
            .bind(Value::Text(guid_to_db(id)))
            .bind(Value::Text(type_name.clone()))
            .bind(Value::Text(format!("item-{}", id.simple())));
        connection.execute(&insert).await.expect("item");
    }
    drop(connection);

    let service = FerrofinItemPersistenceService::new(db.clone());
    let done = service
        .rekey_items(&[ItemRekey {
            from,
            to,
            type_name,
            dirs: Vec::new(),
            merged: vec![to],
            extra: false,
        }])
        .await
        .expect("rekey");
    assert_eq!(done.len(), 1, "the move was made");

    let mut connection = db.acquire().await.expect("acquire");
    let mut select = Sql::new(r#"SELECT "Id" FROM "BaseItems" WHERE "Id" IN (?, ?) ORDER BY "Id""#);
    select
        .bind(Value::Text(guid_to_db(from)))
        .bind(Value::Text(guid_to_db(to)));
    connection
        .fetch_all(&select)
        .await
        .expect("read")
        .iter()
        .map(|row| row.text("Id").unwrap_or_default().to_owned())
        .collect()
}

#[tokio::test]
async fn rekey_fold_runs_on_both_backends() {
    use ferrofin_db::store::guid_to_db;

    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let expected = exercise_rekey_fold(&sqlite).await;
    assert_eq!(
        expected,
        vec![guid_to_db(uuid::Uuid::from_u128(0xE001))],
        "the two rows are one, under the target id"
    );

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = exercise_rekey_fold(&test.db).await;
    test.cleanup().await;
    assert_eq!(expected, actual);
}

/// Folds a loser item's user-data into the target: each user keeps the row
/// that wins (later play, then more plays), on either backend.
#[allow(clippy::too_many_lines)] // one linear scenario over the store
async fn exercise_merge_user_data(db: &Database) -> Vec<(String, String)> {
    use ferrofin_db::store::guid_to_db;

    use crate::item_persistence_service::merge_user_data;

    let loser = uuid::Uuid::from_u128(0xD000);
    let to = uuid::Uuid::from_u128(0xD001);
    let loser_wins = uuid::Uuid::from_u128(0xD002);
    let target_wins = uuid::Uuid::from_u128(0xD003);
    let mut connection = db.acquire_writer().await.expect("writer");
    for (table, column, id) in [
        ("UserData", "ItemId", guid_to_db(loser)),
        ("UserData", "ItemId", guid_to_db(to)),
        ("Users", "Id", guid_to_db(loser_wins)),
        ("Users", "Id", guid_to_db(target_wins)),
        ("BaseItems", "Id", guid_to_db(loser)),
        ("BaseItems", "Id", guid_to_db(to)),
    ] {
        let mut clear = Sql::new(format!("DELETE FROM \"{table}\" WHERE \"{column}\" = ?"));
        clear.bind(Value::Text(id));
        connection.execute(&clear).await.expect("clear");
    }
    for id in [loser, to] {
        let mut insert = Sql::new(
            r#"INSERT INTO "BaseItems"
               ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
                "IsSeries", "IsVirtualItem", "Type")
               VALUES (?, 0, 0, 0, 0, 0, 0, 0, 'Movie')"#,
        );
        insert.bind(Value::Text(guid_to_db(id)));
        connection.execute(&insert).await.expect("item");
    }
    seed_user(&mut connection, loser_wins).await;
    seed_user(&mut connection, target_wins).await;
    // The loser's guid key is renamed to the target's, so the two rows meet.
    let loser_key = loser.to_string();
    let target_key = to.to_string();
    for (user, item, key, plays, played) in [
        (
            loser_wins,
            loser,
            loser_key.as_str(),
            5_i64,
            "2025-01-01 00:00:00",
        ),
        (
            loser_wins,
            to,
            target_key.as_str(),
            1,
            "2024-01-01 00:00:00",
        ),
        (
            target_wins,
            loser,
            loser_key.as_str(),
            1,
            "2024-01-01 00:00:00",
        ),
        (
            target_wins,
            to,
            target_key.as_str(),
            9,
            "2025-01-01 00:00:00",
        ),
    ] {
        let mut insert = Sql::new(
            r#"INSERT INTO "UserData"
               ("ItemId", "UserId", "CustomDataKey", "IsFavorite", "PlayCount",
                "PlaybackPositionTicks", "Played", "LastPlayedDate")
               VALUES (?, ?, ?, 0, ?, 0, 0, ?)"#,
        );
        insert
            .bind(Value::Text(guid_to_db(item)))
            .bind(Value::Text(guid_to_db(user)))
            .bind(Value::Text(key.to_owned()))
            .bind(Value::Integer(plays))
            .bind(Value::Text(played.to_owned()));
        connection.execute(&insert).await.expect("user data");
    }

    merge_user_data(&mut connection, loser, to)
        .await
        .expect("merge");

    let mut select = Sql::new(
        r#"SELECT "UserId", "CustomDataKey", "PlayCount" FROM "UserData"
           WHERE "ItemId" = ? ORDER BY "UserId", "CustomDataKey""#,
    );
    select.bind(Value::Text(guid_to_db(to)));
    connection
        .fetch_all(&select)
        .await
        .expect("read")
        .iter()
        .map(|row| {
            (
                row.text("UserId").unwrap_or_default().to_owned(),
                format!(
                    "{}|{}",
                    row.text("CustomDataKey").unwrap_or_default(),
                    row.integer("PlayCount").unwrap_or_default()
                ),
            )
        })
        .collect()
}

#[tokio::test]
async fn merge_user_data_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let expected = exercise_merge_user_data(&sqlite).await;
    assert_eq!(expected.len(), 2, "{expected:?}");
    let target_key = uuid::Uuid::from_u128(0xD001).to_string();
    assert_eq!(
        expected[0].1,
        format!("{target_key}|5"),
        "the loser's later play survives"
    );
    assert_eq!(
        expected[1].1,
        format!("{target_key}|9"),
        "the target's later play survives"
    );

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = exercise_merge_user_data(&test.db).await;
    test.cleanup().await;
    assert_eq!(expected, actual);
}

/// One renamed user-data key per user: the row that wins (later play, then
/// more plays) stays, on either backend.
async fn exercise_keep_one(db: &Database) -> Vec<(String, String)> {
    use ferrofin_db::store::guid_to_db;

    use crate::item_persistence_service::keep_one_of_renamed_keys;

    let item = uuid::Uuid::from_u128(0xC000);
    let older = uuid::Uuid::from_u128(0xC001);
    let newer = uuid::Uuid::from_u128(0xC002);
    let mut connection = db.acquire_writer().await.expect("writer");
    for (table, column, id) in [
        ("UserData", "ItemId", guid_to_db(item)),
        ("Users", "Id", guid_to_db(older)),
        ("Users", "Id", guid_to_db(newer)),
        ("BaseItems", "Id", guid_to_db(item)),
    ] {
        let mut clear = Sql::new(format!("DELETE FROM \"{table}\" WHERE \"{column}\" = ?"));
        clear.bind(Value::Text(id));
        connection.execute(&clear).await.expect("clear");
    }
    let mut insert = Sql::new(
        r#"INSERT INTO "BaseItems"
           ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
            "IsSeries", "IsVirtualItem", "Type")
           VALUES (?, 0, 0, 0, 0, 0, 0, 0, 'Movie')"#,
    );
    insert.bind(Value::Text(guid_to_db(item)));
    connection.execute(&insert).await.expect("item");
    seed_user(&mut connection, older).await;
    seed_user(&mut connection, newer).await;
    // For `older`, the old key wins; for `newer`, the new one.
    for (user, key, plays, played) in [
        (older, "old-key", 10_i64, "2025-01-01 00:00:00"),
        (older, "new-key", 1, "2024-01-01 00:00:00"),
        (newer, "old-key", 1, "2024-01-01 00:00:00"),
        (newer, "new-key", 10, "2025-01-01 00:00:00"),
    ] {
        let mut insert = Sql::new(
            r#"INSERT INTO "UserData"
               ("ItemId", "UserId", "CustomDataKey", "IsFavorite", "PlayCount",
                "PlaybackPositionTicks", "Played", "LastPlayedDate")
               VALUES (?, ?, ?, 0, ?, 0, 0, ?)"#,
        );
        insert
            .bind(Value::Text(guid_to_db(item)))
            .bind(Value::Text(guid_to_db(user)))
            .bind(Value::Text(key.to_owned()))
            .bind(Value::Integer(plays))
            .bind(Value::Text(played.to_owned()));
        connection.execute(&insert).await.expect("user data");
    }

    keep_one_of_renamed_keys(&mut connection, &guid_to_db(item), ("old-key", "new-key"))
        .await
        .expect("keep");

    let mut select = Sql::new(
        r#"SELECT "UserId", "CustomDataKey" FROM "UserData"
           WHERE "ItemId" = ? ORDER BY "UserId""#,
    );
    select.bind(Value::Text(guid_to_db(item)));
    connection
        .fetch_all(&select)
        .await
        .expect("read")
        .iter()
        .map(|row| {
            (
                row.text("UserId").unwrap_or_default().to_owned(),
                row.text("CustomDataKey").unwrap_or_default().to_owned(),
            )
        })
        .collect()
}

#[tokio::test]
async fn keep_one_of_renamed_keys_runs_on_both_backends() {
    use ferrofin_db::store::guid_to_db;

    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let expected = exercise_keep_one(&sqlite).await;
    assert_eq!(expected.len(), 2);
    assert_eq!(expected[0].1, "old-key", "the older user keeps the old key");
    assert_eq!(expected[1].1, "new-key", "the newer user keeps the new key");
    assert_eq!(expected[0].0, guid_to_db(uuid::Uuid::from_u128(0xC001)));

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = exercise_keep_one(&test.db).await;
    test.cleanup().await;
    assert_eq!(expected, actual);
}

/// Two user-data rows for one user disagree; the later play wins and the other
/// row is brought into line, the same on both backends.
async fn exercise_agree_user_data(db: &Database) -> Vec<(String, i64, i64)> {
    use ferrofin_db::store::guid_to_db;

    use crate::item_persistence_service::agree_user_data;

    let item = uuid::Uuid::from_u128(0x6000);
    let user = uuid::Uuid::from_u128(0x6001);
    let mut connection = db.acquire_writer().await.expect("writer");
    for (table, column, id) in [
        ("UserData", "ItemId", guid_to_db(item)),
        ("Users", "Id", guid_to_db(user)),
        ("BaseItems", "Id", guid_to_db(item)),
    ] {
        let mut clear = Sql::new(format!("DELETE FROM \"{table}\" WHERE \"{column}\" = ?"));
        clear.bind(Value::Text(id));
        connection.execute(&clear).await.expect("clear");
    }
    let mut insert = Sql::new(
        r#"INSERT INTO "BaseItems"
           ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
            "IsSeries", "IsVirtualItem", "Type")
           VALUES (?, 0, 0, 0, 0, 0, 0, 0, 'Movie')"#,
    );
    insert.bind(Value::Text(guid_to_db(item)));
    connection.execute(&insert).await.expect("item");
    seed_user(&mut connection, user).await;
    // Two rows for one user: the older play is the one that must give way.
    for (key, played, favorite, plays) in [
        ("key-a", "2024-01-01 00:00:00", 0_i64, 1_i64),
        ("key-b", "2025-01-01 00:00:00", 1, 5),
    ] {
        let mut insert = Sql::new(
            r#"INSERT INTO "UserData"
               ("ItemId", "UserId", "CustomDataKey", "IsFavorite", "PlayCount",
                "PlaybackPositionTicks", "Played", "LastPlayedDate")
               VALUES (?, ?, ?, ?, ?, 0, 0, ?)"#,
        );
        insert
            .bind(Value::Text(guid_to_db(item)))
            .bind(Value::Text(guid_to_db(user)))
            .bind(Value::Text(key.to_owned()))
            .bind(Value::Integer(favorite))
            .bind(Value::Integer(plays))
            .bind(Value::Text(played.to_owned()));
        connection.execute(&insert).await.expect("user data");
    }
    drop(connection);

    let mut connection = db.acquire_writer().await.expect("writer");
    agree_user_data(&mut connection, item).await.expect("agree");
    let mut select = Sql::new(
        r#"SELECT "CustomDataKey", "PlayCount", "IsFavorite" FROM "UserData"
           WHERE "ItemId" = ? ORDER BY "CustomDataKey""#,
    );
    select.bind(Value::Text(guid_to_db(item)));
    connection
        .fetch_all(&select)
        .await
        .expect("read")
        .iter()
        .map(|row| {
            (
                row.text("CustomDataKey").unwrap_or_default().to_owned(),
                row.integer("PlayCount").unwrap_or_default(),
                row.integer("IsFavorite").unwrap_or_default(),
            )
        })
        .collect()
}

#[tokio::test]
async fn agree_user_data_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let expected = exercise_agree_user_data(&sqlite).await;
    assert_eq!(expected.len(), 2);
    assert!(
        expected
            .iter()
            .all(|(_, plays, favorite)| *plays == 5 && *favorite == 1),
        "the later play wins: {expected:?}"
    );

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = exercise_agree_user_data(&test.db).await;
    test.cleanup().await;
    assert_eq!(expected, actual, "both backends agree the same way");
}

/// The identity keys of a seeded episode, resolved through the ported chain.
async fn exercise_load_keys(db: &Database) -> Option<Vec<String>> {
    use ferrofin_db::store::guid_to_db;
    use ferrofin_model::data::BaseItemKind;

    use crate::item_type_lookup::stored_type_name;
    use crate::user_data_key_repository::load_keys;

    // Fixed ids: both backends must resolve the same rows.
    let series = uuid::Uuid::from_u128(0x5000);
    let episode = uuid::Uuid::from_u128(0x5001);
    let mut connection = db.acquire_writer().await.expect("writer");
    for id in [series, episode] {
        let mut clear = Sql::new(r#"DELETE FROM "BaseItems" WHERE "Id" = ?"#);
        clear.bind(Value::Text(guid_to_db(id)));
        connection.execute(&clear).await.expect("clear");
    }
    // The series first, then the episode that names it.
    for (id, kind, parent, series_id) in [
        (series, BaseItemKind::Series, None, None),
        (episode, BaseItemKind::Episode, Some(series), Some(series)),
    ] {
        let mut insert = Sql::new(
            r#"INSERT INTO "BaseItems"
               ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
                "IsSeries", "IsVirtualItem", "Type", "ParentId", "SeriesId")
               VALUES (?, 0, 0, 0, 0, 0, 0, 0, ?, ?, ?)"#,
        );
        insert.bind(Value::Text(guid_to_db(id))).bind(Value::Text(
            stored_type_name(kind).unwrap_or_default().to_owned(),
        ));
        match parent {
            Some(parent) => insert.bind(Value::Text(guid_to_db(parent))),
            None => insert.bind_typed(Value::Null, "text"),
        };
        match series_id {
            Some(series) => insert.bind(Value::Text(guid_to_db(series))),
            None => insert.bind_typed(Value::Null, "text"),
        };
        connection.execute(&insert).await.expect("item");
    }
    drop(connection);

    let mut connection = db.acquire().await.expect("acquire");
    load_keys(&mut connection, episode).await.expect("keys")
}

#[tokio::test]
async fn load_keys_agrees_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let expected = exercise_load_keys(&sqlite).await.expect("sqlite keys");
    assert!(!expected.is_empty(), "the reference resolves no key");

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = exercise_load_keys(&test.db).await.expect("postgres keys");
    test.cleanup().await;
    assert_eq!(expected, actual, "the key resolver agrees on both backends");
}

/// The ancestor rows of `item`, sorted.
async fn ancestors(db: &Database, item: uuid::Uuid) -> Vec<String> {
    use ferrofin_db::store::guid_to_db;

    let mut connection = db.acquire().await.expect("acquire");
    let mut sql = Sql::new(
        r#"SELECT "ParentItemId" FROM "AncestorIds" WHERE "ItemId" = ? ORDER BY "ParentItemId""#,
    );
    sql.bind(Value::Text(guid_to_db(item)));
    let mut rows: Vec<String> = connection
        .fetch_all(&sql)
        .await
        .expect("ancestors")
        .iter()
        .filter_map(|row| row.text("ParentItemId").map(str::to_owned))
        .collect();
    rows.sort();
    rows
}

/// The parent chain is written, then only its stale rows are removed on a
/// second pass.
async fn exercise_parent_ancestors(db: &Database) {
    use ferrofin_db::store::guid_to_db;
    use ferrofin_traits::persistence::ItemPersistenceService as _;

    use crate::item_persistence_service::FerrofinItemPersistenceService;

    let a = uuid::Uuid::new_v4();
    let b = uuid::Uuid::new_v4();
    let c = uuid::Uuid::new_v4();

    let mut connection = db.acquire_writer().await.expect("writer");
    connection
        .execute(&Sql::new(r#"DELETE FROM "AncestorIds""#))
        .await
        .expect("clear ancestors");
    // A -> B -> C, inserted child-last so each parent exists first.
    for (id, parent) in [(c, None), (b, Some(c)), (a, Some(b))] {
        let mut clear = Sql::new(r#"DELETE FROM "BaseItems" WHERE "Id" = ?"#);
        clear.bind(Value::Text(guid_to_db(id)));
        connection.execute(&clear).await.expect("clear item");
        let mut insert = Sql::new(
            r#"INSERT INTO "BaseItems"
               ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
                "IsSeries", "IsVirtualItem", "Type", "ParentId")
               VALUES (?, 0, 0, 0, 0, 0, 0, 0, ?, ?)"#,
        );
        insert
            .bind(Value::Text(guid_to_db(id)))
            .bind(Value::Text("Movie".to_owned()));
        match parent {
            Some(parent) => insert.bind(Value::Text(guid_to_db(parent))),
            None => insert.bind_typed(Value::Null, "text"),
        };
        connection.execute(&insert).await.expect("item");
    }
    drop(connection);

    let service = FerrofinItemPersistenceService::new(db.clone());
    service.set_parent_ancestors(&[a]).await.expect("ancestors");
    let mut expected = vec![guid_to_db(b), guid_to_db(c)];
    expected.sort();
    assert_eq!(ancestors(db, a).await, expected, "the whole chain");

    // Move A under C: B leaves the chain and its row must go.
    let mut connection = db.acquire_writer().await.expect("writer");
    let mut update = Sql::new(r#"UPDATE "BaseItems" SET "ParentId" = ? WHERE "Id" = ?"#);
    update
        .bind(Value::Text(guid_to_db(c)))
        .bind(Value::Text(guid_to_db(a)));
    connection.execute(&update).await.expect("reparent");
    drop(connection);

    service
        .set_parent_ancestors(&[a])
        .await
        .expect("ancestors again");
    assert_eq!(
        ancestors(db, a).await,
        vec![guid_to_db(c)],
        "the stale row is gone"
    );
}

#[tokio::test]
async fn parent_ancestors_run_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_parent_ancestors(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_parent_ancestors(&test.db).await;
    test.cleanup().await;
}

/// A repair marker written twice is one row, through either backend.
async fn exercise_mark_repair_done(db: &Database) {
    use crate::item_persistence_service::FerrofinItemPersistenceService;

    let mut connection = db.acquire_writer().await.expect("writer");
    connection
        .execute(&Sql::new(
            r#"DELETE FROM "FerrofinMeta" WHERE "Key" = 'qa_repair'"#,
        ))
        .await
        .expect("clear");
    FerrofinItemPersistenceService::mark_repair_done_in(&mut connection, "qa_repair")
        .await
        .expect("first");
    FerrofinItemPersistenceService::mark_repair_done_in(&mut connection, "qa_repair")
        .await
        .expect("second");
    let rows = connection
        .fetch_all(&Sql::new(
            r#"SELECT "Value" FROM "FerrofinMeta" WHERE "Key" = 'qa_repair'"#,
        ))
        .await
        .expect("read");
    assert_eq!(rows.len(), 1, "the upsert is idempotent");
    assert_eq!(rows[0].text("Value"), Some("1"));
}

#[tokio::test]
async fn mark_repair_done_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_mark_repair_done(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_mark_repair_done(&test.db).await;
    test.cleanup().await;
}

#[tokio::test]
async fn intro_skipper_rekey_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_rekey(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_rekey(&test.db).await;
    test.cleanup().await;
}

#[tokio::test]
async fn intro_skipper_writes_run_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_intro_skipper_writes(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_intro_skipper_writes(&test.db).await;
    test.cleanup().await;
}

#[tokio::test]
async fn intro_skipper_segments_read_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_intro_skipper(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_intro_skipper(&test.db).await;
    test.cleanup().await;
}

#[tokio::test]
async fn update_people_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_update_people(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_update_people(&test.db).await;
    test.cleanup().await;
}

#[tokio::test]
async fn resolved_person_item_id_reads_a_row_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_resolved_person(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_resolved_person(&test.db).await;
    test.cleanup().await;
}

#[tokio::test]
async fn person_items_for_write_materializes_a_person_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_person_items(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_person_items(&test.db).await;
    test.cleanup().await;
}

#[tokio::test]
async fn peoples_rows_dedup_case_insensitively_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_people_rows(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_people_rows(&test.db).await;
    test.cleanup().await;
}

#[tokio::test]
async fn insert_credit_rows_writes_a_credit_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_insert_credits(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_insert_credits(&test.db).await;
    test.cleanup().await;
}

/// A playlist's shares are read in a defined order, one is removed through a
/// neutral write transaction, and the playlist's `Data` is re-synced from the
/// tables: on either backend.
#[allow(clippy::too_many_lines)] // one linear scenario: seed, read, remove, sync
async fn exercise_playlist_shares(db: &Database) -> (Vec<(String, bool)>, Vec<String>, usize) {
    use ferrofin_db::store::guid_to_db;
    use ferrofin_model::data::BaseItemKind;
    use ferrofin_traits::collections::PlaylistManager as _;

    use crate::collection_manager::FerrofinPlaylistManager;
    use crate::item_type_lookup::stored_type_name;

    let playlist = uuid::Uuid::from_u128(0xE000);
    let owner = uuid::Uuid::from_u128(0xE010);
    let first = uuid::Uuid::from_u128(0xE011);
    let second = uuid::Uuid::from_u128(0xE012);
    let playlist_type = stored_type_name(BaseItemKind::Playlist)
        .unwrap_or_default()
        .to_owned();
    let data = serde_json::json!({
        "OwnerUserId": owner.to_string(),
        "OpenAccess": true,
        "Shares": [
            {"UserId": first.to_string(), "CanEdit": true},
            {"UserId": second.to_string(), "CanEdit": false},
        ],
    })
    .to_string();

    let mut connection = db.acquire_writer().await.expect("writer");
    for table in ["FerrofinPlaylistShares", "FerrofinPlaylists"] {
        connection
            .execute(&Sql::new(format!("DELETE FROM \"{table}\"")))
            .await
            .expect("clear");
    }
    let mut clear = Sql::new(r#"DELETE FROM "BaseItems" WHERE "Id" = ?"#);
    clear.bind(Value::Text(guid_to_db(playlist)));
    connection.execute(&clear).await.expect("clear playlist");
    let mut insert = Sql::new(
        r#"INSERT INTO "BaseItems"
           ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
            "IsSeries", "IsVirtualItem", "Type", "Data")
           VALUES (?, 0, 0, 0, 0, 0, 0, 0, ?, ?)"#,
    );
    insert
        .bind(Value::Text(guid_to_db(playlist)))
        .bind(Value::Text(playlist_type))
        .bind(Value::Text(data));
    connection.execute(&insert).await.expect("playlist");
    let mut insert = Sql::new(
        r#"INSERT INTO "FerrofinPlaylists" ("PlaylistId", "OwnerUserId", "OpenAccess")
           VALUES (?, ?, 1)"#,
    );
    insert
        .bind(Value::Text(guid_to_db(playlist)))
        .bind(Value::Text(guid_to_db(owner)));
    connection.execute(&insert).await.expect("permissions");
    // Stored in the given order: first, then second.
    for (position, (user, can_edit)) in [(first, 1_i64), (second, 0_i64)].into_iter().enumerate() {
        let mut insert = Sql::new(
            r#"INSERT INTO "FerrofinPlaylistShares" ("PlaylistId", "UserId", "CanEdit", "SortOrder")
               VALUES (?, ?, ?, ?)"#,
        );
        insert
            .bind(Value::Text(guid_to_db(playlist)))
            .bind(Value::Text(guid_to_db(user)))
            .bind(Value::Integer(can_edit))
            .bind(Value::Integer(i64::try_from(position).unwrap_or(i64::MAX)));
        connection.execute(&insert).await.expect("share");
    }
    drop(connection);

    let temporary = tempfile::tempdir().expect("tempdir");
    let paths: std::sync::Arc<dyn ferrofin_traits::system::ServerApplicationPaths> =
        std::sync::Arc::new(crate::app_paths::FerrofinServerApplicationPaths::new(
            temporary.path(),
            temporary.path().join("log"),
            temporary.path().join("config"),
            temporary.path().join("cache"),
            temporary.path().join("web"),
        ));
    let manager = FerrofinPlaylistManager::new(
        db.clone(),
        crate::test_support::library_manager_over(db.clone()),
        crate::test_support::item_repository_over(db.clone()),
        paths,
    );

    let shares = manager.get_playlist_shares(playlist).await.expect("shares");
    let listed: Vec<(String, bool)> = shares
        .iter()
        .map(|share| (share.user_id.to_string(), share.can_edit))
        .collect();
    manager
        .remove_user_from_shares(playlist, first, &shares[0])
        .await
        .expect("remove");
    let remaining: Vec<String> = manager
        .get_playlist_shares(playlist)
        .await
        .expect("shares after")
        .iter()
        .map(|share| share.user_id.to_string())
        .collect();

    let mut connection = db.acquire().await.expect("acquire");
    let mut read = Sql::new(r#"SELECT "Data" FROM "BaseItems" WHERE "Id" = ?"#);
    read.bind(Value::Text(guid_to_db(playlist)));
    let rows = connection.fetch_all(&read).await.expect("read data");
    drop(connection);
    let synced: serde_json::Value =
        serde_json::from_str(rows[0].text("Data").unwrap_or_default()).expect("json");
    let synced = synced["Shares"].as_array().map_or(0, Vec::len);
    (listed, remaining, synced)
}

#[tokio::test]
async fn playlist_shares_run_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let expected = exercise_playlist_shares(&sqlite).await;
    assert_eq!(
        expected.0,
        vec![
            (uuid::Uuid::from_u128(0xE011).to_string(), true),
            (uuid::Uuid::from_u128(0xE012).to_string(), false),
        ]
    );
    assert_eq!(expected.1, vec![uuid::Uuid::from_u128(0xE012).to_string()]);
    assert_eq!(expected.2, 1, "the Data sync kept the remaining share");

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = exercise_playlist_shares(&test.db).await;
    test.cleanup().await;
    assert_eq!(expected, actual);
}

/// The library manager's answers that never reach a repository: the id guards
/// of `item_exists`, the image-type guard of `swap_images` and a chapter read
/// with no chapter manager. On a PostgreSQL-backed database they must answer
/// the same without asking for the SQLite pool.
async fn exercise_library_manager_guards(db: &Database) -> (Vec<bool>, String, bool) {
    use std::sync::Arc;

    use ferrofin_model::entities::ImageType;
    use ferrofin_traits::library::LibraryManager as _;

    use crate::item_count_service::FerrofinItemCountService;
    use crate::item_persistence_service::FerrofinItemPersistenceService;
    use crate::item_repository::FerrofinItemRepository;
    use crate::item_type_lookup::ItemTypeLookup;
    use crate::library_manager::FerrofinLibraryManager;
    use crate::people_repository::FerrofinPeopleRepository;

    let lookup: Arc<dyn ferrofin_traits::persistence::ItemTypeLookup> =
        Arc::new(ItemTypeLookup::new());
    let manager = FerrofinLibraryManager::new(
        Arc::new(FerrofinItemRepository::new(db.clone(), lookup)),
        Arc::new(FerrofinItemCountService::new(db.clone())),
        Arc::new(FerrofinItemPersistenceService::new(db.clone())),
        Arc::new(FerrofinPeopleRepository::new(db.clone())),
    );
    // The nil id and the placeholder row (id 1) are "not an item" before any
    // query runs.
    let exists = vec![
        manager.item_exists(uuid::Uuid::nil()).await.expect("nil"),
        manager
            .item_exists(uuid::Uuid::from_u128(1))
            .await
            .expect("placeholder"),
    ];
    let error = manager
        .swap_images(uuid::Uuid::from_u128(2), ImageType::Primary, 0, 1)
        .await
        .expect_err("a primary holds one image");
    let chapter = manager
        .get_chapter_image(uuid::Uuid::from_u128(2), 0)
        .await
        .expect("chapter");
    (exists, error.to_string(), chapter.is_none())
}

#[tokio::test]
async fn library_manager_guards_agree_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let expected = exercise_library_manager_guards(&sqlite).await;
    assert_eq!(expected.0, vec![false, false]);
    assert!(
        expected.1.contains("backdrops and chapters"),
        "{}",
        expected.1
    );
    assert!(expected.2, "no chapter manager, no chapter image");

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = exercise_library_manager_guards(&test.db).await;
    test.cleanup().await;
    assert_eq!(expected, actual);
}

// ── the HA coordination tables (ferrofin-db::cluster) ──────────────────────

/// A sink that records what a committed write invalidated, in order.
#[derive(Debug, Default)]
struct RecordedInvalidations {
    events: std::sync::Mutex<Vec<(String, String)>>,
}

impl RecordedInvalidations {
    fn take(&self) -> Vec<(String, String)> {
        std::mem::take(&mut *self.events.lock().expect("events"))
    }
}

impl ferrofin_db::invalidation::InvalidationSink for RecordedInvalidations {
    fn invalidated(&self, invalidation: ferrofin_db::invalidation::Invalidation<'_>) {
        self.events
            .lock()
            .expect("events")
            .push((invalidation.cache.to_owned(), invalidation.key.to_owned()));
    }
}

/// The database clock is the backend's, in epoch milliseconds.
async fn exercise_database_clock(db: &Database) {
    let mut connection = db.acquire().await.expect("acquire");
    let clock = format!(
        "SELECT {} AS \"Now\"",
        ferrofin_db::dialect::now_ms(connection.dialect())
    );
    let rows = connection.fetch_all(&Sql::new(clock)).await.expect("clock");
    let database_now = rows[0].integer("Now").expect("an integer clock");
    drop(connection);
    let process_now = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("after the epoch")
            .as_millis(),
    )
    .unwrap_or(i64::MAX);
    assert!(
        (database_now - process_now).abs() < 60_000,
        "database clock {database_now} vs process {process_now}"
    );
}

/// The bus is durable, monotonic, filtered, resumable and pruned.
async fn exercise_bus(db: &Database) {
    use ferrofin_db::cluster;

    let mut transaction = db.begin().await.expect("begin");
    let first = cluster::publish(
        &mut transaction,
        "cache",
        Some("user:a"),
        r#"{"v":1,"kind":"invalidate"}"#,
        60_000,
    )
    .await
    .expect("publish");
    let second = cluster::publish(
        &mut transaction,
        "session",
        None,
        r#"{"v":1,"kind":"session"}"#,
        60_000,
    )
    .await
    .expect("publish");
    let expired = cluster::publish(&mut transaction, "cache", Some("user:b"), "{}", 0)
        .await
        .expect("publish");
    transaction.commit().await.expect("commit");
    assert!(first < second && second < expired, "ids are monotonic");

    let mut connection = db.acquire().await.expect("acquire");
    let all = cluster::read_since(&mut connection, 0, &[], 100)
        .await
        .expect("read");
    assert_eq!(
        all.iter().map(|message| message.id).collect::<Vec<_>>(),
        vec![first, second],
        "the expired row is not delivered"
    );
    assert_eq!(all[0].topic, "cache");
    assert_eq!(all[0].key.as_deref(), Some("user:a"));
    assert_eq!(all[0].payload, r#"{"v":1,"kind":"invalidate"}"#);
    assert_eq!(all[1].key, None);

    let sessions = cluster::read_since(&mut connection, 0, &["session"], 100)
        .await
        .expect("read topic");
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].id, second);
    let after_first = cluster::read_since(&mut connection, first, &[], 100)
        .await
        .expect("read after");
    assert_eq!(after_first.len(), 1, "the cursor skips what it saw");
    let limited = cluster::read_since(&mut connection, 0, &[], 1)
        .await
        .expect("read limit");
    assert_eq!(limited.len(), 1);
    assert_eq!(
        cluster::max_id(&mut connection).await.expect("max"),
        expired
    );
    assert_eq!(
        cluster::min_id(&mut connection).await.expect("min"),
        Some(first)
    );

    cluster::save_cursor(&mut connection, "pod-a", "cache", first)
        .await
        .expect("save cursor");
    assert_eq!(
        cluster::cursor(&mut connection, "pod-a", "cache")
            .await
            .expect("cursor"),
        Some(first)
    );
    cluster::save_cursor(&mut connection, "pod-a", "cache", second)
        .await
        .expect("save cursor");
    assert_eq!(
        cluster::cursor(&mut connection, "pod-a", "cache")
            .await
            .expect("cursor"),
        Some(second)
    );
    assert_eq!(
        cluster::cursor(&mut connection, "pod-b", "cache")
            .await
            .expect("cursor"),
        None
    );

    assert_eq!(cluster::prune(&mut connection).await.expect("prune"), 1);
    assert_eq!(cluster::max_id(&mut connection).await.expect("max"), second);
}

/// Presence registers, heartbeats, expires by injection and sweeps.
async fn exercise_presence(db: &Database) {
    use ferrofin_db::cluster;

    let mut connection = db.acquire().await.expect("acquire");
    cluster::register_instance(
        &mut connection,
        "pod-a",
        Some("alpha"),
        "0.4.1",
        "starting",
        30_000,
    )
    .await
    .expect("register");
    cluster::register_instance(&mut connection, "pod-b", None, "0.4.1", "serving", 30_000)
        .await
        .expect("register");
    let live = cluster::live_instances(&mut connection)
        .await
        .expect("live");
    assert_eq!(live.len(), 2);
    let started = live[0].started_at_ms;
    assert_eq!(
        live[0].capabilities, "{}",
        "an unreported pod keeps the column default"
    );
    assert_eq!(live[0].max_jobs, 1);
    assert_eq!(live[0].max_hw_jobs, 0);

    // Capabilities are written once and a heartbeat leaves them alone.
    cluster::set_instance_capabilities(
        &mut connection,
        "pod-a",
        r#"{"encoders":["h264_qsv"],"hwaccels":["qsv"],"max_jobs":2,"max_hw_jobs":1}"#,
        2,
        1,
    )
    .await
    .expect("capabilities");
    cluster::heartbeat_instance(&mut connection, "pod-a", "serving", 30_000)
        .await
        .expect("heartbeat");
    let live = cluster::live_instances(&mut connection)
        .await
        .expect("live");
    assert_eq!(live[0].role, "serving");
    assert_eq!(
        live[0].started_at_ms, started,
        "a heartbeat keeps the start"
    );
    assert_eq!(live[0].max_jobs, 2);
    assert_eq!(live[0].max_hw_jobs, 1);
    assert!(
        live[0].capabilities.contains("h264_qsv"),
        "placement reads the probe's set: {}",
        live[0].capabilities
    );

    let now = ferrofin_db::dialect::now_ms(connection.dialect());
    connection
        .execute(&Sql::new(format!(
            r#"UPDATE "FerrofinInstances" SET "ExpiresAtMs" = {now} - 1 WHERE "Id" = 'pod-b'"#
        )))
        .await
        .expect("expire pod-b");
    let live = cluster::live_instances(&mut connection)
        .await
        .expect("live");
    assert_eq!(live.len(), 1, "the expired pod is invisible");
    assert_eq!(
        cluster::prune_instances(&mut connection)
            .await
            .expect("sweep"),
        1
    );
    assert_eq!(
        cluster::remove_instance(&mut connection, "pod-a")
            .await
            .expect("remove"),
        1
    );
    assert_eq!(
        cluster::live_instances(&mut connection)
            .await
            .expect("live")
            .len(),
        0
    );
}

/// Config versions: ensure, lock in a transaction, bump under it.
async fn exercise_config_versions(db: &Database) {
    use ferrofin_db::cluster;

    let mut transaction = db.begin().await.expect("begin");
    cluster::ensure_config_version(&mut transaction, "system.xml")
        .await
        .expect("ensure");
    assert_eq!(
        cluster::lock_config_version(&mut transaction, "system.xml")
            .await
            .expect("lock"),
        0
    );
    assert_eq!(
        cluster::bump_config_version(&mut transaction, "system.xml", Some("pod-a"))
            .await
            .expect("bump"),
        1
    );
    transaction.commit().await.expect("commit");
    let mut connection = db.acquire().await.expect("acquire");
    assert_eq!(
        cluster::bump_config_version(&mut connection, "system.xml", None)
            .await
            .expect("bump"),
        2
    );
}

/// A committed invalidation reaches the sink; none does after it is cleared.
fn exercise_invalidation_sink(db: &Database) {
    let sink = std::sync::Arc::new(RecordedInvalidations::default());
    db.set_invalidation_sink(sink.clone());
    db.invalidate_user_policy("u1");
    db.invalidate_all_user_policies();
    db.invalidate_libraries();
    db.invalidate_live_tv_tuner_hosts();
    assert_eq!(
        sink.take(),
        vec![
            ("rows".to_owned(), "user:u1".to_owned()),
            ("rows".to_owned(), "all".to_owned()),
            ("rows".to_owned(), "libraries".to_owned()),
            ("rows".to_owned(), "tuners".to_owned()),
        ]
    );
    db.clear_invalidation_sink();
    db.invalidate_libraries();
    assert!(
        sink.take().is_empty(),
        "no invalidation after the sink was cleared"
    );
}

/// The session rows: upsert keeps one row per key, expiry is invisible at
/// once and swept, versions are optimistic, ownership lapses, and a
/// live-stream release under either id drops one viewer exactly once.
#[allow(clippy::too_many_lines)]
async fn exercise_session_rows(db: &Database) {
    use ferrofin_db::cluster_sessions::{self, LiveStreamSessionRecord, SessionRecord};

    let mut connection = db.acquire().await.expect("acquire");
    let mut record = SessionRecord {
        id: "0123456789abcdef0123456789abcdef".to_owned(),
        session_key: "webdevice0123456789abcdef0123456789abcdef".to_owned(),
        user_id: Some("11111111-2222-3333-4444-555555555555".to_owned()),
        user_name: Some("alice".to_owned()),
        client: Some("Web".to_owned()),
        device_id: "device-1".to_owned(),
        device_name: Some("Chrome".to_owned()),
        application_version: Some("1.0".to_owned()),
        remote_end_point: Some("127.0.0.1".to_owned()),
        server_id: Some("server-1".to_owned()),
        capabilities: "{}".to_owned(),
        play_state: "{}".to_owned(),
        now_playing_queue: "[]".to_owned(),
        additional_users: "[]".to_owned(),
        last_activity_at_ms: 1,
        last_playback_check_in_at_ms: 1,
        heartbeat_at_ms: 1,
        expires_at_ms: i64::MAX,
        ..SessionRecord::default()
    };
    let inserted = cluster_sessions::upsert(&mut connection, &record)
        .await
        .expect("insert");
    assert_eq!(inserted.id, record.id);
    assert_eq!(inserted.row_version, 0);
    assert_eq!(
        cluster_sessions::by_key(&mut connection, &record.session_key)
            .await
            .expect("by key")
            .map(|row| row.id),
        Some(record.id.clone())
    );
    assert_eq!(
        cluster_sessions::by_id(&mut connection, &record.id)
            .await
            .expect("by id")
            .map(|row| row.client),
        Some(Some("Web".to_owned()))
    );

    // A touch through the session key keeps one row and bumps its version.
    record.client = Some("Android".to_owned());
    let updated = cluster_sessions::upsert(&mut connection, &record)
        .await
        .expect("touch");
    assert_eq!(updated.row_version, 1, "the conflict updated, not inserted");
    assert_eq!(updated.client.as_deref(), Some("Android"));
    assert_eq!(
        cluster_sessions::live(&mut connection)
            .await
            .expect("live")
            .len(),
        1
    );

    // Optimistic update: the stale version loses, the current one wins.
    let mut next = updated.clone();
    next.user_name = Some("alice2".to_owned());
    assert!(
        cluster_sessions::update(&mut connection, &next, updated.row_version - 1)
            .await
            .expect("stale update")
            .is_none(),
        "an old version must not overwrite"
    );
    let next = cluster_sessions::update(&mut connection, &next, updated.row_version)
        .await
        .expect("update")
        .expect("the current version wins");
    assert_eq!(next.row_version, 2);
    assert_eq!(next.user_name.as_deref(), Some("alice2"));

    // Activity refreshes the idle deadline from the database clock.
    assert_eq!(
        cluster_sessions::touch(&mut connection, &record.id, 60_000)
            .await
            .expect("touch"),
        1
    );
    let touched = cluster_sessions::by_id(&mut connection, &record.id)
        .await
        .expect("by id")
        .expect("still live");
    assert!(
        touched.expires_at_ms > 60_000 && touched.expires_at_ms < i64::MAX,
        "touch wrote a fresh deadline, not the old one: {}",
        touched.expires_at_ms
    );

    // An expired row is invisible at once, and the sweep removes it.
    let now = ferrofin_db::dialect::now_ms(connection.dialect());
    connection
        .execute(&Sql::new(format!(
            r#"UPDATE "FerrofinSessions" SET "ExpiresAtMs" = {now} - 1 WHERE "Id" = '{}'"#,
            record.id
        )))
        .await
        .expect("expire");
    assert!(
        cluster_sessions::by_id(&mut connection, &record.id)
            .await
            .expect("by id")
            .is_none(),
        "an expired session is invisible before the sweep"
    );
    assert_eq!(
        cluster_sessions::live(&mut connection)
            .await
            .expect("live")
            .len(),
        0
    );
    assert_eq!(
        cluster_sessions::expire_sessions(&mut connection, 10)
            .await
            .expect("sweep"),
        vec![record.id.clone()]
    );

    // Ownership: two sockets, a heartbeat, then a lapsed owner is cleared.
    let mut record = record.clone();
    record.expires_at_ms = i64::MAX;
    cluster_sessions::upsert(&mut connection, &record)
        .await
        .expect("reinsert");
    for _ in 0..2 {
        cluster_sessions::claim_owner(&mut connection, &record.id, "pod-a", 60_000)
            .await
            .expect("claim");
    }
    let owned = cluster_sessions::by_id(&mut connection, &record.id)
        .await
        .expect("by id")
        .expect("row");
    assert_eq!(owned.owner_instance_id.as_deref(), Some("pod-a"));
    assert_eq!(owned.socket_count, 2);
    assert_eq!(
        cluster_sessions::heartbeat_owner(&mut connection, &record.id, "pod-a", 60_000)
            .await
            .expect("heartbeat"),
        1
    );
    connection
        .execute(&Sql::new(format!(
            r#"UPDATE "FerrofinSessions" SET "OwnerExpiresAtMs" = {now} - 1 WHERE "Id" = '{}'"#,
            record.id
        )))
        .await
        .expect("lapse");
    assert_eq!(
        cluster_sessions::expire_owners(&mut connection)
            .await
            .expect("expire owners"),
        1
    );
    let unowned = cluster_sessions::by_id(&mut connection, &record.id)
        .await
        .expect("by id")
        .expect("row survives its owner");
    assert_eq!(unowned.owner_instance_id, None);
    assert_eq!(unowned.socket_count, 0);

    // Admission: the count is per user, the lock is transaction-scoped.
    assert_eq!(
        cluster_sessions::count_for_user(&mut connection, "11111111-2222-3333-4444-555555555555")
            .await
            .expect("count"),
        1
    );
    drop(connection);
    let mut transaction = db.begin().await.expect("begin");
    cluster_sessions::lock_admission(&mut transaction, "11111111-2222-3333-4444-555555555555")
        .await
        .expect("lock");
    transaction.commit().await.expect("commit");
    let mut connection = db.acquire().await.expect("acquire");

    // Live-stream pairing: a duplicate release under either id counts once.
    cluster_sessions::add_live_stream_session(&mut connection, "live-1", "s-a", "p-a")
        .await
        .expect("pair a");
    cluster_sessions::add_live_stream_session(&mut connection, "live-1", "s-b", "p-b")
        .await
        .expect("pair b");
    let released =
        cluster_sessions::release_live_stream_session(&mut connection, "live-1", "s-a", "p-a")
            .await
            .expect("release a");
    assert_eq!(released.removed, vec![("s-a".to_owned(), "p-a".to_owned())]);
    assert_eq!(released.remaining, 1, "the other viewer still holds it");
    let again =
        cluster_sessions::release_live_stream_session(&mut connection, "live-1", "s-a", "p-a")
            .await
            .expect("duplicate release");
    assert!(
        again.removed.is_empty(),
        "a duplicate release removes nothing"
    );
    assert_eq!(again.remaining, 1);
    assert_eq!(
        cluster_sessions::live_stream_sessions(&mut connection, "live-1")
            .await
            .expect("viewers"),
        vec![LiveStreamSessionRecord {
            live_stream_id: "live-1".to_owned(),
            session_id: "s-b".to_owned(),
            play_session_id: "p-b".to_owned(),
        }]
    );
    assert_eq!(
        cluster_sessions::release_session_from_live_streams(&mut connection, "s-b")
            .await
            .expect("release session"),
        vec!["live-1".to_owned()],
        "the last viewer closes the stream"
    );
    assert_eq!(
        cluster_sessions::live_stream_sessions(&mut connection, "live-1")
            .await
            .expect("viewers")
            .len(),
        0
    );
    assert_eq!(
        cluster_sessions::release_socket(&mut connection, &record.id)
            .await
            .expect("release socket"),
        1
    );
    assert!(
        cluster_sessions::delete(&mut connection, &record.id)
            .await
            .expect("delete")
            .is_some()
    );
    assert!(
        cluster_sessions::by_id(&mut connection, &record.id)
            .await
            .expect("by id")
            .is_none()
    );
}

#[tokio::test]
async fn cluster_session_tables_run_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_session_rows(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_session_rows(&test.db).await;
    test.cleanup().await;
}

#[tokio::test]
async fn cluster_tables_run_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_database_clock(&sqlite).await;
    exercise_bus(&sqlite).await;
    exercise_presence(&sqlite).await;
    exercise_config_versions(&sqlite).await;
    exercise_invalidation_sink(&sqlite);

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_database_clock(&test.db).await;
    exercise_bus(&test.db).await;
    exercise_presence(&test.db).await;
    exercise_config_versions(&test.db).await;
    exercise_invalidation_sink(&test.db);
    test.cleanup().await;
}

/// Inserts one `BaseItems` row with the columns the item-repository reads look
/// at, on whichever backend `connection` is.
#[allow(clippy::too_many_arguments)]
async fn seed_base_item(
    connection: &mut ferrofin_db::executor::DbConnection,
    id: uuid::Uuid,
    type_name: &str,
    is_folder: bool,
    parent: Option<uuid::Uuid>,
    primary_version: Option<uuid::Uuid>,
    owner: Option<uuid::Uuid>,
    locked: bool,
    data: Option<&str>,
) {
    use ferrofin_db::store::guid_to_db;
    use ferrofin_db::transfer::Value;

    let mut insert = Sql::new(
        r#"INSERT INTO "BaseItems"
           ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
            "IsSeries", "IsVirtualItem", "Type", "ParentId", "PrimaryVersionId",
            "OwnerId", "Data")
           VALUES (?, ?, 0, ?, 0, 0, 0, 0, ?, ?, ?, ?, ?)"#,
    );
    insert.bind(Value::Text(guid_to_db(id)));
    insert.bind(Value::Integer(i64::from(is_folder)));
    insert.bind(Value::Integer(i64::from(locked)));
    insert.bind(Value::Text(type_name.to_owned()));
    for value in [
        parent.map(guid_to_db),
        primary_version.map(guid_to_db),
        owner.map(guid_to_db),
    ] {
        match value {
            Some(value) => insert.bind(Value::Text(value)),
            None => insert.bind_typed(Value::Null, "text"),
        };
    }
    match data {
        Some(data) => insert.bind(Value::Text(data.to_owned())),
        None => insert.bind_typed(Value::Null, "text"),
    };
    connection.execute(&insert).await.expect("item");
}

/// Runs the ported `item_repository` reads over a seeded item tree.
#[allow(clippy::too_many_lines)] // one seeded tree, then every ported read over it
async fn exercise_item_repository(db: &Database) {
    use crate::item_repository::{
        FerrofinItemRepository, has_linked_children, library_ids, query_user,
        resolve_descendant_query, rows_by_primary_flagged, select_item_rows,
    };
    use crate::item_type_lookup::{ItemTypeLookup, stored_type_name};
    use ferrofin_db::enums::ItemValueType;
    use ferrofin_db::store::guid_to_db;
    use ferrofin_db::transfer::Value;
    use ferrofin_model::data::BaseItemKind;
    use ferrofin_traits::options::InternalItemsQuery;
    use ferrofin_traits::persistence::ItemRepository as _;
    use std::sync::Arc;
    use uuid::Uuid;

    let repository = FerrofinItemRepository::new(db.clone(), Arc::new(ItemTypeLookup::new()));
    let id = Uuid::from_u128;
    let [
        top,
        parent,
        child,
        version,
        sub_version,
        locked,
        collection,
        extra,
        merged,
        sub_merged,
        playlist,
        linked_folder,
        music_artist,
        user,
    ] = [
        0xB001, 0xB002, 0xB003, 0xB004, 0xB005, 0xB006, 0xB007, 0xB008, 0xB009, 0xB00A, 0xB00B,
        0xB00C, 0xB00D, 0xB100,
    ]
    .map(id);
    let folder = stored_type_name(BaseItemKind::Folder).expect("folder");
    let movie = stored_type_name(BaseItemKind::Movie).expect("movie");
    let video = stored_type_name(BaseItemKind::Video).expect("video");
    let collection_folder = stored_type_name(BaseItemKind::CollectionFolder).expect("collection");
    let playlist_type = stored_type_name(BaseItemKind::Playlist).expect("playlist");
    let music_artist_type = stored_type_name(BaseItemKind::MusicArtist).expect("artist");

    let mut connection = db.acquire_writer().await.expect("writer");
    for (item, type_name, is_folder, parent, primary, owner, locked_flag, data) in [
        (top, folder, true, None, None, None, false, None),
        (parent, folder, true, Some(top), None, None, false, None),
        (
            child,
            movie,
            false,
            Some(parent),
            Some(version),
            None,
            false,
            None,
        ),
        (version, video, false, None, None, None, false, None),
        (
            sub_version,
            video,
            false,
            None,
            Some(version),
            None,
            false,
            None,
        ),
        (locked, movie, false, None, None, None, true, None),
        (
            collection,
            collection_folder,
            true,
            None,
            None,
            None,
            false,
            Some(r#"{"PhysicalFolderIds":[]}"#),
        ),
        (
            extra,
            video,
            false,
            None,
            Some(child),
            Some(child),
            false,
            None,
        ),
        (merged, video, false, None, Some(child), None, false, None),
        (
            sub_merged,
            video,
            false,
            None,
            Some(merged),
            None,
            false,
            None,
        ),
        (playlist, playlist_type, true, None, None, None, false, None),
        (linked_folder, folder, true, None, None, None, false, None),
        (
            music_artist,
            music_artist_type,
            false,
            None,
            None,
            None,
            false,
            None,
        ),
    ] {
        seed_base_item(
            &mut connection,
            item,
            type_name,
            is_folder,
            parent,
            primary,
            owner,
            locked_flag,
            data,
        )
        .await;
    }
    let mut insert_user = Sql::new(
        r#"INSERT INTO "Users"
           ("Id", "AuthenticationProviderId", "DisplayCollectionsView", "DisplayMissingEpisodes",
            "EnableAutoLogin", "EnableLocalPassword", "EnableNextEpisodeAutoPlay",
            "EnableUserPreferenceAccess", "HidePlayedInLatest", "InternalId",
            "InvalidLoginAttemptCount", "MaxActiveSessions", "MustUpdatePassword",
            "PasswordResetProviderId", "PlayDefaultAudioTrack", "RememberAudioSelections",
            "RememberSubtitleSelections", "RowVersion", "SubtitleMode", "SyncPlayAccess",
            "Username", "NormalizedUsername")
           VALUES (?, 'Default', 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 'Default', 0, 0, 0, 0, 0, 0, ?, ?)"#,
    );
    insert_user.bind(Value::Text(guid_to_db(user)));
    insert_user.bind(Value::Text("watcher".to_owned()));
    insert_user.bind(Value::Text("WATCHER".to_owned()));
    connection.execute(&insert_user).await.expect("user");

    // A provider id, spelled uppercase while the read folds case.
    let mut provider = Sql::new(
        r#"INSERT INTO "BaseItemProviders" ("ItemId", "ProviderId", "ProviderValue")
           VALUES (?, 'IMDB', ?)"#,
    );
    provider.bind(Value::Text(guid_to_db(child)));
    provider.bind(Value::Text("tt-1".to_owned()));
    connection.execute(&provider).await.expect("provider");

    // Linked children: the playlist links a movie twice and a folder once, so
    // both the repeated-member read and the descendant walk have data.
    for (sort, linked) in [(0, child), (1, child), (2, linked_folder)] {
        let mut link = Sql::new(
            r#"INSERT INTO "LinkedChildren" ("ParentId", "ChildId", "ChildType", "SortOrder")
               VALUES (?, ?, 1, ?)"#,
        );
        link.bind(Value::Text(guid_to_db(playlist)));
        link.bind(Value::Text(guid_to_db(linked)));
        link.bind(Value::Integer(sort));
        connection.execute(&link).await.expect("link");
    }
    let mut meta = Sql::new(
        r#"INSERT INTO "FerrofinPlaylists" ("PlaylistId", "OwnerUserId", "OpenAccess")
           VALUES (?, ?, 1)"#,
    );
    meta.bind(Value::Text(guid_to_db(playlist)));
    meta.bind(Value::Text(guid_to_db(user)));
    connection.execute(&meta).await.expect("playlist meta");
    let mut share = Sql::new(
        r#"INSERT INTO "FerrofinPlaylistShares" ("PlaylistId", "UserId", "CanEdit", "SortOrder")
           VALUES (?, ?, 1, 0)"#,
    );
    share.bind(Value::Text(guid_to_db(playlist)));
    share.bind(Value::Text(guid_to_db(user)));
    connection.execute(&share).await.expect("playlist share");

    // One studios value and one genre value, each mapped to an item.
    let studios = i64::from(i32::from(ItemValueType::Studios));
    let genre = i64::from(i32::from(ItemValueType::Genre));
    for (value_id, value_type, value, item) in [
        ("studio-1", studios, "Acme", child),
        ("genre-1", genre, "Comedy", child),
    ] {
        let mut insert_value = Sql::new(
            r#"INSERT INTO "ItemValues" ("ItemValueId", "Type", "Value", "CleanValue")
               VALUES (?, ?, ?, ?)"#,
        );
        insert_value
            .bind(Value::Text(value_id.to_owned()))
            .bind(Value::Integer(value_type))
            .bind(Value::Text(value.to_owned()))
            .bind(Value::Text(value.to_owned()));
        connection.execute(&insert_value).await.expect("value");
        let mut mapping =
            Sql::new(r#"INSERT INTO "ItemValuesMap" ("ItemValueId", "ItemId") VALUES (?, ?)"#);
        mapping
            .bind(Value::Text(value_id.to_owned()))
            .bind(Value::Text(guid_to_db(item)));
        connection.execute(&mapping).await.expect("mapping");
    }
    drop(connection);

    // Single-row reads.
    let stored = |item: Uuid| guid_to_db(item);
    let row = repository
        .retrieve_item(child)
        .await
        .expect("retrieve")
        .expect("found");
    assert_eq!(row.id, stored(child));
    assert!(repository.item_exists(child).await.expect("exists"));
    assert!(!repository.item_exists(id(0xB0FF)).await.expect("missing"));
    assert_eq!(
        repository.locked_item_ids().await.expect("locked"),
        vec![locked]
    );
    let chain = repository
        .get_ancestor_chain(child)
        .await
        .expect("chain")
        .expect("some");
    assert_eq!(
        chain.iter().map(|row| row.id.clone()).collect::<Vec<_>>(),
        vec![stored(parent), stored(top)],
        "nearest ancestor first"
    );

    // Version reads.
    let mut versions = repository
        .get_items_by_primary_version(version)
        .await
        .expect("by primary");
    versions.sort_by(|a, b| a.id.cmp(&b.id));
    assert_eq!(
        versions
            .iter()
            .map(|row| row.id.clone())
            .collect::<Vec<_>>(),
        vec![stored(child), stored(sub_version)]
    );
    assert_eq!(
        repository
            .get_merged_version_ids(child)
            .await
            .expect("merged"),
        vec![merged],
        "the owner's extra is not a merged version"
    );
    let batch = repository
        .get_items_by_primary_version_batch(&[version])
        .await
        .expect("batch");
    assert_eq!(batch.get(&version).map(Vec::len), Some(2));
    let flagged = rows_by_primary_flagged(db, &[child])
        .await
        .expect("flagged");
    let mut flags: Vec<(String, bool)> = flagged[&child]
        .iter()
        .map(|(row, has_versions)| (row.id.clone(), *has_versions))
        .collect();
    flags.sort();
    assert_eq!(
        flags,
        vec![(stored(extra), false), (stored(merged), true)],
        "only the row another row points at has versions"
    );

    // Case-folded provider read and the id-chunked row reads.
    assert_eq!(
        repository
            .get_items_with_provider_id("imdb")
            .await
            .expect("provider"),
        vec![(child, "tt-1".to_owned())]
    );
    let rows = select_item_rows(db, r#""ParentId""#, &[parent])
        .await
        .expect("select rows");
    assert_eq!(
        rows.iter().map(|row| row.id.clone()).collect::<Vec<_>>(),
        vec![stored(child)]
    );
    let mut stored_rows = repository
        .retrieve_items(&[child, locked])
        .await
        .expect("retrieve items");
    stored_rows.sort_by(|a, b| a.id.cmp(&b.id));
    assert_eq!(
        stored_rows
            .iter()
            .map(|row| row.id.clone())
            .collect::<Vec<_>>(),
        vec![stored(child), stored(locked)]
    );
    let flagged_batch = repository
        .get_items_by_primary_version_batch_flagged(&[child])
        .await
        .expect("flagged batch");
    let mut flags: Vec<(String, bool)> = flagged_batch[&child]
        .iter()
        .map(|(row, has_versions)| (row.id.clone(), *has_versions))
        .collect();
    flags.sort();
    assert_eq!(flags, vec![(stored(extra), false), (stored(merged), true)]);

    // User, libraries and link presence.
    let user_row = query_user(db, user).await.expect("user").expect("found");
    assert_eq!(user_row.username, "watcher");
    assert!(
        library_ids(db)
            .await
            .expect("libraries")
            .contains(&stored(collection))
    );
    assert!(has_linked_children(db, playlist).await.expect("linked"));
    assert!(!has_linked_children(db, top).await.expect("unlinked"));

    // The descendant walk follows links through the json expansion.
    let resolved = resolve_descendant_query(
        db,
        &InternalItemsQuery {
            descendant_of_id: Some(playlist),
            ..InternalItemsQuery::default()
        },
    )
    .await
    .expect("descendants")
    .expect("resolved");
    let roots = resolved.descendant_roots.expect("roots");
    assert!(roots.link_roots.contains(&linked_folder), "{roots:?}");
    assert!(roots.closure_roots.contains(&linked_folder), "{roots:?}");

    // Playlist members with their access columns, a repeated member held once.
    let with_access = repository
        .get_playlist_items_with_access(playlist, user, 1)
        .await
        .expect("playlist items");
    assert_eq!(
        with_access
            .members
            .items
            .iter()
            .map(|row| row.id.clone())
            .collect::<Vec<_>>(),
        vec![stored(child), stored(linked_folder)]
    );
    assert_eq!(with_access.members.entries, vec![0, 0, 1]);
    let access = with_access.access.expect("access");
    assert_eq!(access.owner_user_id, Some(stored(user)));
    assert_eq!(access.open_access, Some(1));
    assert_eq!(access.share_can_edit, Some(1));

    // The generic QuerySink statements run on either backend.
    assert_eq!(
        repository.get_studio_names().await.expect("studio names"),
        vec!["Acme".to_owned()]
    );
    assert_eq!(
        repository.get_genre_names().await.expect("genre names"),
        vec!["Comedy".to_owned()]
    );
}

#[tokio::test]
async fn item_repository_reads_run_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_item_repository(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_item_repository(&test.db).await;
    test.cleanup().await;
}

/// `row_exists` sees a stored `BaseItems` row and reports nothing for an id
/// with no row.
async fn exercise_row_exists(db: &Database) {
    use ferrofin_db::store::guid_to_db;

    use crate::item_persistence_service::row_exists;

    let present = uuid::Uuid::from_u128(0xAB01);
    let absent = uuid::Uuid::from_u128(0xAB02);
    let mut connection = db.acquire_writer().await.expect("writer");
    let mut clear = Sql::new(r#"DELETE FROM "BaseItems" WHERE "Id" = ?"#);
    clear.bind(Value::Text(guid_to_db(present)));
    connection.execute(&clear).await.expect("clear");
    let mut insert = Sql::new(
        r#"INSERT INTO "BaseItems"
           ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
            "IsSeries", "IsVirtualItem", "Type")
           VALUES (?, 0, 0, 0, 0, 0, 0, 0, ?)"#,
    );
    insert
        .bind(Value::Text(guid_to_db(present)))
        .bind(Value::Text("Movie".to_owned()));
    connection.execute(&insert).await.expect("item");
    drop(connection);

    assert!(row_exists(db, present).await.expect("present"));
    assert!(!row_exists(db, absent).await.expect("absent"));
}

#[tokio::test]
async fn row_exists_reads_either_backend() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_row_exists(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_row_exists(&test.db).await;
    test.cleanup().await;
}

/// Inserts a minimal `BaseItems` row (the NOT NULL columns and `Type`) through
/// the neutral connection.
async fn insert_stub_item(connection: &mut dyn DbExec, id: uuid::Uuid, kind: &str) {
    use ferrofin_db::store::guid_to_db;

    let mut insert = Sql::new(
        r#"INSERT INTO "BaseItems"
           ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
            "IsSeries", "IsVirtualItem", "Type")
           VALUES (?, 0, 0, 0, 0, 0, 0, 0, ?)"#,
    );
    insert
        .bind(Value::Text(guid_to_db(id)))
        .bind(Value::Text(kind.to_owned()));
    connection.execute(&insert).await.expect("stub item");
}

/// `add_ancestors_in` records every ancestor that has a row and skips one that
/// has none.
async fn exercise_add_ancestors(db: &Database) {
    use ferrofin_db::store::guid_to_db;

    use crate::library_structure_repository::add_ancestors_in;

    let item = uuid::Uuid::from_u128(0xAC01);
    let first = uuid::Uuid::from_u128(0xAC02);
    let second = uuid::Uuid::from_u128(0xAC03);
    let missing = uuid::Uuid::from_u128(0xAC04);
    let mut connection = db.acquire_writer().await.expect("writer");
    connection
        .execute(&Sql::new(r#"DELETE FROM "AncestorIds""#))
        .await
        .expect("clear ancestors");
    connection
        .execute(&Sql::new(r#"DELETE FROM "BaseItems""#))
        .await
        .expect("clear items");
    for (id, kind) in [
        (item, "Playlist"),
        (first, "Folder"),
        (second, "CollectionFolder"),
    ] {
        insert_stub_item(&mut connection, id, kind).await;
    }

    add_ancestors_in(&mut connection, item, &[first, second, missing])
        .await
        .expect("ancestors");

    let mut read = Sql::new(
        r#"SELECT "ParentItemId" FROM "AncestorIds" WHERE "ItemId" = ? ORDER BY "ParentItemId""#,
    );
    read.bind(Value::Text(guid_to_db(item)));
    let rows = connection.fetch_all(&read).await.expect("read");
    let ids: Vec<String> = rows
        .iter()
        .filter_map(|row| row.text("ParentItemId").map(str::to_owned))
        .collect();
    assert_eq!(ids, vec![guid_to_db(first), guid_to_db(second)]);
}

#[tokio::test]
async fn add_ancestors_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_add_ancestors(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_add_ancestors(&test.db).await;
    test.cleanup().await;
}

/// `set_provider_ids_in` inserts a provider id and replaces its value on a
/// second write, keeping the other providers, on either backend.
async fn exercise_set_provider_ids(db: &Database) {
    use ferrofin_db::store::guid_to_db;

    use crate::item_persistence_service::set_provider_ids_in;

    let item = uuid::Uuid::from_u128(0xAD01);
    let mut connection = db.acquire_writer().await.expect("writer");
    for table in ["BaseItemProviders", "BaseItems"] {
        let column = if table == "BaseItems" { "Id" } else { "ItemId" };
        let mut clear = Sql::new(format!("DELETE FROM \"{table}\" WHERE \"{column}\" = ?"));
        clear.bind(Value::Text(guid_to_db(item)));
        connection.execute(&clear).await.expect("clear");
    }
    insert_stub_item(&mut connection, item, "Movie").await;

    set_provider_ids_in(
        &mut connection,
        item,
        &[
            ("Tmdb".to_owned(), "1".to_owned()),
            ("Imdb".to_owned(), "tt1".to_owned()),
        ],
    )
    .await
    .expect("first");
    set_provider_ids_in(
        &mut connection,
        item,
        &[("Tmdb".to_owned(), "2".to_owned())],
    )
    .await
    .expect("second");

    let mut read = Sql::new(
        r#"SELECT "ProviderId", "ProviderValue" FROM "BaseItemProviders"
           WHERE "ItemId" = ? ORDER BY "ProviderId""#,
    );
    read.bind(Value::Text(guid_to_db(item)));
    let rows = connection.fetch_all(&read).await.expect("read");
    let pairs: Vec<(String, String)> = rows
        .iter()
        .map(|row| {
            (
                row.text("ProviderId").unwrap_or_default().to_owned(),
                row.text("ProviderValue").unwrap_or_default().to_owned(),
            )
        })
        .collect();
    assert_eq!(
        pairs,
        vec![
            ("Imdb".to_owned(), "tt1".to_owned()),
            ("Tmdb".to_owned(), "2".to_owned()),
        ]
    );
}

#[tokio::test]
async fn set_provider_ids_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_set_provider_ids(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_set_provider_ids(&test.db).await;
    test.cleanup().await;
}

/// `share_playlist_in` keeps one row per user and a re-share replaces its
/// `CanEdit`, on either backend.
async fn exercise_share_playlist(db: &Database) {
    use ferrofin_db::store::guid_to_db;

    use crate::item_data::share_playlist_in;

    let playlist = uuid::Uuid::from_u128(0xAE01);
    let user = uuid::Uuid::from_u128(0xAE02);
    let mut connection = db.acquire_writer().await.expect("writer");
    let mut clear = Sql::new(r#"DELETE FROM "FerrofinPlaylistShares" WHERE "PlaylistId" = ?"#);
    clear.bind(Value::Text(guid_to_db(playlist)));
    connection.execute(&clear).await.expect("clear shares");
    let mut clear = Sql::new(r#"DELETE FROM "BaseItems" WHERE "Id" = ?"#);
    clear.bind(Value::Text(guid_to_db(playlist)));
    connection.execute(&clear).await.expect("clear playlist");
    insert_stub_item(&mut connection, playlist, "Playlist").await;

    share_playlist_in(&mut connection, playlist, user, false)
        .await
        .expect("share");
    share_playlist_in(&mut connection, playlist, user, true)
        .await
        .expect("re-share");

    let mut read = Sql::new(
        r#"SELECT "CanEdit" FROM "FerrofinPlaylistShares"
           WHERE "PlaylistId" = ? AND "UserId" = ?"#,
    );
    read.bind(Value::Text(guid_to_db(playlist)));
    read.bind(Value::Text(guid_to_db(user)));
    let rows = connection.fetch_all(&read).await.expect("read");
    assert_eq!(rows.len(), 1, "one share row per user");
    assert_eq!(
        rows[0].integer("CanEdit"),
        Some(1),
        "the re-share replaced it"
    );
}

#[tokio::test]
async fn share_playlist_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_share_playlist(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_share_playlist(&test.db).await;
    test.cleanup().await;
}

/// `stamp_playlist_in` writes the media type and the last-added date, and a
/// `None` leaves each as it is, on either backend.
async fn exercise_stamp_playlist(db: &Database) {
    use ferrofin_db::store::{datetime_to_db, guid_to_db};

    use crate::item_persistence_service::stamp_playlist_in;

    let playlist = uuid::Uuid::from_u128(0xAF01);
    let added = chrono::DateTime::parse_from_rfc3339("2024-01-02T03:04:05Z")
        .expect("date")
        .with_timezone(&chrono::Utc);
    let stored = datetime_to_db(added);
    let mut connection = db.acquire_writer().await.expect("writer");
    let mut clear = Sql::new(r#"DELETE FROM "BaseItems" WHERE "Id" = ?"#);
    clear.bind(Value::Text(guid_to_db(playlist)));
    connection.execute(&clear).await.expect("clear");
    insert_stub_item(&mut connection, playlist, "Playlist").await;

    stamp_playlist_in(&mut connection, playlist, Some("Video"), Some(added))
        .await
        .expect("stamp");
    stamp_playlist_in(&mut connection, playlist, None, None)
        .await
        .expect("no-op");

    let mut read =
        Sql::new(r#"SELECT "MediaType", "DateLastMediaAdded" FROM "BaseItems" WHERE "Id" = ?"#);
    read.bind(Value::Text(guid_to_db(playlist)));
    let rows = connection.fetch_all(&read).await.expect("read");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].text("MediaType"), Some("Video"));
    assert_eq!(rows[0].text("DateLastMediaAdded"), Some(stored.as_str()));
}

#[tokio::test]
async fn stamp_playlist_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_stamp_playlist(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_stamp_playlist(&test.db).await;
    test.cleanup().await;
}

/// `rename_named_item_in` rewrites the name, the clean name and the sort name,
/// the sort name from the stored forced sort title, on either backend.
async fn exercise_rename_named_item(db: &Database) {
    use ferrofin_db::store::guid_to_db;
    use ferrofin_model::data::BaseItemKind;

    use crate::item_persistence_service::rename_named_item_in;

    let item = uuid::Uuid::from_u128(0xB001);
    let mut connection = db.acquire_writer().await.expect("writer");
    let mut clear = Sql::new(r#"DELETE FROM "BaseItems" WHERE "Id" = ?"#);
    clear.bind(Value::Text(guid_to_db(item)));
    connection.execute(&clear).await.expect("clear");
    insert_stub_item(&mut connection, item, "Playlist").await;
    let mut forced = Sql::new(r#"UPDATE "BaseItems" SET "ForcedSortName" = ? WHERE "Id" = ?"#);
    forced.bind(Value::Text("The Zed".to_owned()));
    forced.bind(Value::Text(guid_to_db(item)));
    connection.execute(&forced).await.expect("forced");

    rename_named_item_in(
        &mut connection,
        item,
        BaseItemKind::Playlist,
        "The Road Trip",
    )
    .await
    .expect("rename");

    let mut read =
        Sql::new(r#"SELECT "Name", "CleanName", "SortName" FROM "BaseItems" WHERE "Id" = ?"#);
    read.bind(Value::Text(guid_to_db(item)));
    let rows = connection.fetch_all(&read).await.expect("read");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].text("Name"), Some("The Road Trip"));
    assert_eq!(rows[0].text("CleanName"), Some("the road trip"));
    assert_eq!(rows[0].text("SortName"), Some("zed"));
}

#[tokio::test]
async fn rename_named_item_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_rename_named_item(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_rename_named_item(&test.db).await;
    test.cleanup().await;
}

/// `insert_named_item_in` writes a reachable folder row with the parent chain
/// and a NULL `DateModified`, and a path-less non-folder with a `DateModified`,
/// on either backend.
async fn exercise_insert_named_item(db: &Database) {
    use ferrofin_db::store::guid_to_db;
    use ferrofin_model::data::BaseItemKind;

    use crate::item_persistence_service::insert_named_item_in;

    let parent = uuid::Uuid::from_u128(0xB101);
    let boxset = uuid::Uuid::from_u128(0xB102);
    let movie = uuid::Uuid::from_u128(0xB103);
    let mut connection = db.acquire_writer().await.expect("writer");
    connection
        .execute(&Sql::new(r#"DELETE FROM "BaseItems""#))
        .await
        .expect("clear");
    insert_stub_item(&mut connection, parent, "Folder").await;

    insert_named_item_in(
        &mut connection,
        boxset,
        BaseItemKind::BoxSet,
        "Heat 2",
        true,
        Some(parent),
        true,
    )
    .await
    .expect("box set");
    insert_named_item_in(
        &mut connection,
        movie,
        BaseItemKind::Movie,
        "Heat",
        false,
        None,
        false,
    )
    .await
    .expect("movie");

    let mut read = Sql::new(
        r#"SELECT "Name", "SortName", "CleanName", "ParentId", "TopParentId", "IsFolder",
                  "IsLocked", "DateModified", "DateLastSaved" FROM "BaseItems" WHERE "Id" = ?"#,
    );
    read.bind(Value::Text(guid_to_db(boxset)));
    let rows = connection.fetch_all(&read).await.expect("read box set");
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.text("Name"), Some("Heat 2"));
    assert_eq!(row.text("SortName"), Some("heat 0000000002"));
    assert_eq!(row.text("CleanName"), Some("heat 2"));
    assert_eq!(row.text("ParentId"), Some(guid_to_db(parent).as_str()));
    assert_eq!(row.text("TopParentId"), Some(guid_to_db(parent).as_str()));
    assert_eq!(row.integer("IsFolder"), Some(1));
    assert_eq!(row.integer("IsLocked"), Some(1));
    assert_eq!(
        row.get("DateModified"),
        Some(&Value::Null),
        "a folder has none"
    );
    assert!(row.text("DateLastSaved").is_some());

    let mut read = Sql::new(
        r#"SELECT "ParentId", "DateModified", "DateLastSaved" FROM "BaseItems" WHERE "Id" = ?"#,
    );
    read.bind(Value::Text(guid_to_db(movie)));
    let rows = connection.fetch_all(&read).await.expect("read movie");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("ParentId"), Some(&Value::Null));
    assert_eq!(rows[0].text("DateModified"), rows[0].text("DateLastSaved"));
}

#[tokio::test]
async fn insert_named_item_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_insert_named_item(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_insert_named_item(&test.db).await;
    test.cleanup().await;
}

/// `set_data_key_in` adds one key to the stored JSON and keeps the rest, and a
/// missing item is a no-op, on either backend.
async fn exercise_set_data_key(db: &Database) {
    use ferrofin_db::store::guid_to_db;

    use crate::item_data::set_data_key_in;

    let item = uuid::Uuid::from_u128(0xB201);
    let missing = uuid::Uuid::from_u128(0xB202);
    let mut connection = db.acquire_writer().await.expect("writer");
    let mut clear = Sql::new(r#"DELETE FROM "BaseItems" WHERE "Id" IN (?, ?)"#);
    clear.bind(Value::Text(guid_to_db(item)));
    clear.bind(Value::Text(guid_to_db(missing)));
    connection.execute(&clear).await.expect("clear");
    insert_stub_item(&mut connection, item, "Playlist").await;
    let mut seed = Sql::new(r#"UPDATE "BaseItems" SET "Data" = ? WHERE "Id" = ?"#);
    seed.bind(Value::Text(r#"{"Keep":1}"#.to_owned()));
    seed.bind(Value::Text(guid_to_db(item)));
    connection.execute(&seed).await.expect("seed");

    set_data_key_in(&mut connection, item, "Added", serde_json::json!("value"))
        .await
        .expect("set key");
    set_data_key_in(
        &mut connection,
        missing,
        "Added",
        serde_json::json!("value"),
    )
    .await
    .expect("missing is a no-op");

    let mut read = Sql::new(r#"SELECT "Data" FROM "BaseItems" WHERE "Id" = ?"#);
    read.bind(Value::Text(guid_to_db(item)));
    let rows = connection.fetch_all(&read).await.expect("read");
    let data: serde_json::Value =
        serde_json::from_str(rows[0].text("Data").unwrap_or_default()).expect("json");
    assert_eq!(data, serde_json::json!({"Keep": 1, "Added": "value"}));
}

#[tokio::test]
async fn set_data_key_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_set_data_key(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_set_data_key(&test.db).await;
    test.cleanup().await;
}

/// `playlist_permissions_in` reads the owner, open access and the shares of
/// existing users in share order, and `None` without a permission row, on
/// either backend.
async fn exercise_playlist_permissions(db: &Database) -> (bool, usize, Vec<String>) {
    use ferrofin_db::store::guid_to_db;

    use crate::item_data::{playlist_permissions_in, share_playlist_in};

    let playlist = uuid::Uuid::from_u128(0xB301);
    // `second` sorts before `first` by id, so only the stored share order can
    // put `first` first.
    let first = uuid::Uuid::from_u128(0xB311);
    let second = uuid::Uuid::from_u128(0xB310);
    let deleted = uuid::Uuid::from_u128(0xB312);
    let mut connection = db.acquire_writer().await.expect("writer");
    for table in ["FerrofinPlaylistShares", "FerrofinPlaylists"] {
        connection
            .execute(&Sql::new(format!("DELETE FROM \"{table}\"")))
            .await
            .expect("clear");
    }
    let mut clear = Sql::new(r#"DELETE FROM "BaseItems" WHERE "Id" = ?"#);
    clear.bind(Value::Text(guid_to_db(playlist)));
    connection.execute(&clear).await.expect("clear playlist");
    insert_stub_item(&mut connection, playlist, "Playlist").await;
    for user in [first, second] {
        seed_user(&mut connection, user).await;
    }
    let mut owner = Sql::new(
        r#"INSERT INTO "FerrofinPlaylists" ("PlaylistId", "OwnerUserId", "OpenAccess")
           VALUES (?, ?, 1)"#,
    );
    owner.bind(Value::Text(guid_to_db(playlist)));
    owner.bind(Value::Text(guid_to_db(first)));
    connection.execute(&owner).await.expect("permissions");
    for user in [first, second, deleted] {
        share_playlist_in(&mut connection, playlist, user, user == second)
            .await
            .expect("share");
    }

    let permissions = playlist_permissions_in(&mut connection, playlist)
        .await
        .expect("permissions")
        .expect("a row");
    assert_eq!(permissions.owner, Some(first));
    assert!(permissions.open_access);
    let shares: Vec<String> = permissions
        .shares
        .iter()
        .map(|share| share.user_id.to_string())
        .collect();
    assert_eq!(shares, vec![first.to_string(), second.to_string()]);
    assert!(permissions.shares[1].can_edit);

    let absent = uuid::Uuid::from_u128(0xB302);
    let none = playlist_permissions_in(&mut connection, absent)
        .await
        .expect("absent");
    (none.is_none(), shares.len(), shares)
}

#[tokio::test]
async fn playlist_permissions_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let expected = exercise_playlist_permissions(&sqlite).await;
    assert!(expected.0);
    assert_eq!(expected.1, 2);

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = exercise_playlist_permissions(&test.db).await;
    test.cleanup().await;
    assert_eq!(expected, actual);
}

/// `hand_playlist_to_in` makes the heir the owner, drops its share, keeps the
/// rest editors first and re-syncs `Data`, on either backend.
async fn exercise_hand_playlist_to(db: &Database) -> Vec<String> {
    use ferrofin_db::store::guid_to_db;

    use crate::item_data::{hand_playlist_to_in, share_playlist_in};

    let playlist = uuid::Uuid::from_u128(0xB401);
    let first = uuid::Uuid::from_u128(0xB410);
    let heir = uuid::Uuid::from_u128(0xB411);
    let third = uuid::Uuid::from_u128(0xB412);
    let mut connection = db.acquire_writer().await.expect("writer");
    for table in ["FerrofinPlaylistShares", "FerrofinPlaylists"] {
        connection
            .execute(&Sql::new(format!("DELETE FROM \"{table}\"")))
            .await
            .expect("clear");
    }
    let mut clear = Sql::new(r#"DELETE FROM "BaseItems" WHERE "Id" = ?"#);
    clear.bind(Value::Text(guid_to_db(playlist)));
    connection.execute(&clear).await.expect("clear playlist");
    insert_stub_item(&mut connection, playlist, "Playlist").await;
    for user in [first, heir, third] {
        seed_user(&mut connection, user).await;
    }
    let playlist_type =
        crate::item_type_lookup::stored_type_name(ferrofin_model::data::BaseItemKind::Playlist)
            .unwrap_or_default();
    let mut retype = Sql::new(r#"UPDATE "BaseItems" SET "Type" = ? WHERE "Id" = ?"#);
    retype.bind(Value::Text(playlist_type.to_owned()));
    retype.bind(Value::Text(guid_to_db(playlist)));
    connection.execute(&retype).await.expect("playlist type");
    let mut owner = Sql::new(
        r#"INSERT INTO "FerrofinPlaylists" ("PlaylistId", "OwnerUserId", "OpenAccess")
           VALUES (?, ?, 0)"#,
    );
    owner.bind(Value::Text(guid_to_db(playlist)));
    owner.bind(Value::Text(guid_to_db(first)));
    connection.execute(&owner).await.expect("permissions");
    for (user, can_edit) in [(first, true), (heir, false), (third, true)] {
        share_playlist_in(&mut connection, playlist, user, can_edit)
            .await
            .expect("share");
    }

    hand_playlist_to_in(&mut connection, playlist, heir)
        .await
        .expect("hand over");

    let mut read =
        Sql::new(r#"SELECT "OwnerUserId" FROM "FerrofinPlaylists" WHERE "PlaylistId" = ?"#);
    read.bind(Value::Text(guid_to_db(playlist)));
    let rows = connection.fetch_all(&read).await.expect("owner");
    assert_eq!(rows[0].text("OwnerUserId"), Some(guid_to_db(heir).as_str()));

    let mut read = Sql::new(
        r#"SELECT "UserId" FROM "FerrofinPlaylistShares"
           WHERE "PlaylistId" = ? ORDER BY "SortOrder""#,
    );
    read.bind(Value::Text(guid_to_db(playlist)));
    let rows = connection.fetch_all(&read).await.expect("shares");
    let shares: Vec<uuid::Uuid> = rows
        .iter()
        .filter_map(|row| {
            row.text("UserId")
                .and_then(|user| uuid::Uuid::parse_str(user).ok())
        })
        .collect();
    assert_eq!(
        shares,
        [first, third],
        "the remaining shares in share order"
    );

    let mut read = Sql::new(r#"SELECT "Data" FROM "BaseItems" WHERE "Id" = ?"#);
    read.bind(Value::Text(guid_to_db(playlist)));
    let rows = connection.fetch_all(&read).await.expect("data");
    let data: serde_json::Value =
        serde_json::from_str(rows[0].text("Data").unwrap_or_default()).expect("json");
    assert_eq!(data["Shares"].as_array().map_or(0, Vec::len), 2);
    assert_eq!(
        data["OwnerUserId"]
            .as_str()
            .and_then(|owner| uuid::Uuid::parse_str(owner).ok()),
        Some(heir)
    );
    shares.into_iter().map(|share| share.to_string()).collect()
}

#[tokio::test]
async fn hand_playlist_to_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let expected = exercise_hand_playlist_to(&sqlite).await;
    assert_eq!(expected.len(), 2);

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = exercise_hand_playlist_to(&test.db).await;
    test.cleanup().await;
    assert_eq!(expected, actual);
}

/// `folder_at` finds the oldest row stored at the path or its token spelling,
/// by kind only, on either backend.
async fn exercise_folder_at(db: &Database) {
    use ferrofin_db::store::guid_to_db;
    use ferrofin_model::data::BaseItemKind;

    use crate::item_type_lookup::stored_type_name;
    use crate::library_structure_repository::folder_at;

    let oldest = uuid::Uuid::from_u128(0xB500);
    let newer = uuid::Uuid::from_u128(0xB501);
    let other_kind = uuid::Uuid::from_u128(0xB502);
    let path = "/data/boxsets/Heat [boxset]";
    let token = "%AppDataPath%/boxsets/Heat [boxset]";
    let mut connection = db.acquire_writer().await.expect("writer");
    connection
        .execute(&Sql::new(r#"DELETE FROM "BaseItems""#))
        .await
        .expect("clear");
    // Inserted oldest first, and with ascending ids, so rowid order and id
    // order agree.
    for (id, kind, stored, name) in [
        (oldest, BaseItemKind::Folder, path, "Heat"),
        (newer, BaseItemKind::Folder, token, "Heat token"),
        (other_kind, BaseItemKind::BoxSet, path, "Heat box set"),
    ] {
        insert_stub_item(
            &mut connection,
            id,
            stored_type_name(kind).unwrap_or_default(),
        )
        .await;
        let mut set = Sql::new(r#"UPDATE "BaseItems" SET "Path" = ?, "Name" = ? WHERE "Id" = ?"#);
        set.bind(Value::Text(stored.to_owned()));
        set.bind(Value::Text(name.to_owned()));
        set.bind(Value::Text(guid_to_db(id)));
        connection.execute(&set).await.expect("set path");
    }
    drop(connection);

    let found = folder_at(db, BaseItemKind::Folder, path, token)
        .await
        .expect("found")
        .expect("a row");
    assert_eq!(found.id, guid_to_db(oldest));
    assert_eq!(found.path.as_deref(), Some(path));

    let none = folder_at(db, BaseItemKind::Playlist, path, token)
        .await
        .expect("none");
    assert!(none.is_none());
}

#[tokio::test]
async fn folder_at_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_folder_at(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_folder_at(&test.db).await;
    test.cleanup().await;
}

/// `add_parent_chain_in` records the parent and every parent above it, and
/// skips a link whose row does not exist, on either backend.
async fn exercise_add_parent_chain(db: &Database) {
    use ferrofin_db::store::guid_to_db;

    use crate::library_structure_repository::add_parent_chain_in;

    let item = uuid::Uuid::from_u128(0xB601);
    let parent = uuid::Uuid::from_u128(0xB602);
    let grandparent = uuid::Uuid::from_u128(0xB603);
    let root = uuid::Uuid::from_u128(0xB604);
    let missing = uuid::Uuid::from_u128(0xB605);
    let mut connection = db.acquire_writer().await.expect("writer");
    connection
        .execute(&Sql::new(r#"DELETE FROM "AncestorIds""#))
        .await
        .expect("clear ancestors");
    connection
        .execute(&Sql::new(r#"DELETE FROM "BaseItems""#))
        .await
        .expect("clear items");
    for id in [item, parent, grandparent, root] {
        insert_stub_item(&mut connection, id, "Folder").await;
    }
    for (child, above) in [(parent, grandparent), (grandparent, root)] {
        let mut set = Sql::new(r#"UPDATE "BaseItems" SET "ParentId" = ? WHERE "Id" = ?"#);
        set.bind(Value::Text(guid_to_db(above)));
        set.bind(Value::Text(guid_to_db(child)));
        connection.execute(&set).await.expect("parent");
    }

    add_parent_chain_in(&mut connection, item, parent)
        .await
        .expect("chain");
    // A parent with no row is skipped, as its key could not be stored.
    add_parent_chain_in(&mut connection, item, missing)
        .await
        .expect("missing chain");

    let mut read = Sql::new(
        r#"SELECT "ParentItemId" FROM "AncestorIds" WHERE "ItemId" = ? ORDER BY "ParentItemId""#,
    );
    read.bind(Value::Text(guid_to_db(item)));
    let rows = connection.fetch_all(&read).await.expect("read");
    let ids: Vec<String> = rows
        .iter()
        .filter_map(|row| row.text("ParentItemId").map(str::to_owned))
        .collect();
    let mut expected = vec![
        guid_to_db(parent),
        guid_to_db(grandparent),
        guid_to_db(root),
    ];
    expected.sort();
    assert_eq!(ids, expected);
}

#[tokio::test]
async fn add_parent_chain_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise_add_parent_chain(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise_add_parent_chain(&test.db).await;
    test.cleanup().await;
}

/// `new_box_set_folder_and_id` passes over a folder whose id a row already
/// owns, on either backend.
async fn exercise_new_box_set_folder(db: &Database) -> (String, String) {
    use crate::collection_manager::new_box_set_folder_and_id;
    use crate::item_type_lookup::IdDerivation;

    let temporary = tempfile::tempdir().expect("tempdir");
    let collections = temporary.path().join("collections");
    let collections = collections.to_string_lossy().into_owned();
    let mode = IdDerivation::LegacyLowercase;
    let (path, id) = new_box_set_folder_and_id(db, &mode, &collections, "Heat")
        .await
        .expect("folder");
    let mut connection = db.acquire_writer().await.expect("writer");
    insert_stub_item(&mut connection, id, "BoxSet").await;
    drop(connection);
    let (second_path, second_id) = new_box_set_folder_and_id(db, &mode, &collections, "Heat")
        .await
        .expect("second folder");
    assert_ne!(path, second_path, "the taken folder is passed over");
    assert_ne!(id, second_id);
    let name = |path: &str| {
        std::path::Path::new(path)
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .into_owned()
    };
    (name(&path), name(&second_path))
}

#[tokio::test]
async fn new_box_set_folder_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let expected = exercise_new_box_set_folder(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = exercise_new_box_set_folder(&test.db).await;
    test.cleanup().await;
    assert_eq!(expected, actual);
}

/// The SyncPlay group rows: a group and its members round-trip, a second save
/// bumps `RowVersion`, and saving an empty registry removes both.
#[tokio::test]
async fn sync_play_group_rows_round_trip_on_both_backends() {
    async fn exercise(db: &Database) {
        use ferrofin_db::cluster_syncplay::{self, GroupRecord, MemberRecord};

        let mut connection = db.acquire_writer().await.expect("writer");
        cluster_syncplay::save_all(&mut connection, &[])
            .await
            .expect("clear");

        let group = GroupRecord {
            id: uuid::Uuid::from_u128(0x5A1).to_string(),
            name: Some("Movie night".to_owned()),
            state: r#"{"state":"Playing"}"#.to_owned(),
            play_queue: "[]".to_owned(),
            created_at_ms: 1,
            updated_at_ms: 1,
            row_version: 0,
        };
        let members = vec![
            MemberRecord {
                group_id: group.id.clone(),
                session_id: "session-a".to_owned(),
                user_id: Some(uuid::Uuid::from_u128(0xA).to_string()),
                user_name: Some("alice".to_owned()),
                joined_at_ms: 2,
            },
            MemberRecord {
                group_id: group.id.clone(),
                session_id: "session-b".to_owned(),
                user_id: None,
                user_name: None,
                joined_at_ms: 3,
            },
        ];
        cluster_syncplay::save_all(&mut connection, &[(group.clone(), members.clone())])
            .await
            .expect("save");

        let groups = cluster_syncplay::groups(&mut connection)
            .await
            .expect("groups");
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].id, group.id);
        assert_eq!(groups[0].name.as_deref(), Some("Movie night"));
        assert_eq!(groups[0].state, group.state);
        assert_eq!(groups[0].row_version, 0);
        assert_eq!(
            cluster_syncplay::members(&mut connection)
                .await
                .expect("members"),
            members
        );

        cluster_syncplay::save_all(&mut connection, &[(group.clone(), members.clone())])
            .await
            .expect("save again");
        let groups = cluster_syncplay::groups(&mut connection)
            .await
            .expect("groups");
        assert_eq!(groups[0].row_version, 1, "a second save bumps RowVersion");

        cluster_syncplay::save_all(&mut connection, &[])
            .await
            .expect("remove");
        assert_eq!(
            cluster_syncplay::groups(&mut connection)
                .await
                .expect("groups"),
            Vec::new()
        );
        assert_eq!(
            cluster_syncplay::members(&mut connection)
                .await
                .expect("members"),
            Vec::new()
        );
    }

    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise(&test.db).await;
    test.cleanup().await;
}

/// Quick Connect rows: authorization is once, the secret claim is once, and
/// an expired row disappears.
#[tokio::test]
async fn quick_connect_rows_claim_once_on_both_backends() {
    async fn exercise(db: &Database) {
        use ferrofin_db::cluster_quick_connect::{self, RequestRecord};

        let mut connection = db.acquire_writer().await.expect("writer");
        connection
            .execute(&Sql::new(r#"DELETE FROM "FerrofinQuickConnectRequests""#))
            .await
            .expect("clear");

        let request = RequestRecord {
            code: "123456".to_owned(),
            secret: "SECRET".to_owned(),
            device_id: Some("device".to_owned()),
            device_name: Some("Living room".to_owned()),
            client: Some("Web".to_owned()),
            application_version: Some("1.0".to_owned()),
            remote_ip: Some("10.0.0.1".to_owned()),
            ..RequestRecord::default()
        };
        cluster_quick_connect::insert(&mut connection, &request, 600_000)
            .await
            .expect("insert");
        let read = cluster_quick_connect::by_secret(&mut connection, "SECRET")
            .await
            .expect("read")
            .expect("the request");
        assert_eq!(read.code, "123456");
        assert_eq!(read.authenticated, 0);
        assert_eq!(
            cluster_quick_connect::pending_for_ip(&mut connection, Some("10.0.0.1"))
                .await
                .expect("count"),
            1
        );

        let claimed = cluster_quick_connect::claim_authorization(&mut connection, "123456")
            .await
            .expect("authorize")
            .expect("the first authorization wins");
        assert_eq!(claimed.code, "123456");
        assert!(
            cluster_quick_connect::claim_authorization(&mut connection, "123456")
                .await
                .expect("authorize again")
                .is_none(),
            "a second authorization loses"
        );
        cluster_quick_connect::finish_authorization(
            &mut connection,
            "123456",
            "user-1",
            r#"{"token":"t"}"#,
        )
        .await
        .expect("finish");

        let first = cluster_quick_connect::claim(&mut connection, "SECRET")
            .await
            .expect("claim")
            .expect("the first claim wins");
        assert_eq!(first.user_id.as_deref(), Some("user-1"));
        assert_eq!(first.result.as_deref(), Some(r#"{"token":"t"}"#));
        assert!(
            cluster_quick_connect::claim(&mut connection, "SECRET")
                .await
                .expect("claim again")
                .is_none(),
            "the secret is one-time"
        );

        // A request inserted with a negative TTL is already expired.
        cluster_quick_connect::insert(
            &mut connection,
            &RequestRecord {
                code: "999999".to_owned(),
                secret: "OLD".to_owned(),
                ..RequestRecord::default()
            },
            -1,
        )
        .await
        .expect("insert expired");
        cluster_quick_connect::expire(&mut connection)
            .await
            .expect("expire");
        assert!(
            cluster_quick_connect::by_secret(&mut connection, "OLD")
                .await
                .expect("read")
                .is_none()
        );
    }

    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise(&test.db).await;
    test.cleanup().await;
}

/// The transcode-ownership rows: one owner, fenced heartbeat and handoff,
/// takeover after expiry, and a stale owner refused.
#[allow(clippy::too_many_lines)] // one linear scenario: claim, fence, handoff, takeover
#[tokio::test]
async fn transcode_jobs_fence_and_handoff_on_both_backends() {
    #[allow(clippy::too_many_lines)] // the scenario above, once per backend
    async fn exercise(db: &Database) {
        use ferrofin_db::cluster_transcodes::{self, TranscodeJob};

        let mut connection = db.acquire_writer().await.expect("writer");
        connection
            .execute(&Sql::new(r#"DELETE FROM "FerrofinTranscodeJobs""#))
            .await
            .expect("clear");
        let job = TranscodeJob {
            output_id: "out-1".to_owned(),
            play_session_id: Some("play-1".to_owned()),
            staging_dir: "/staging/a".to_owned(),
            playlist_path: "/hls/a.m3u8".to_owned(),
            ..TranscodeJob::default()
        };
        let claimed = TranscodeJob {
            owner_instance_id: Some("pod-a".to_owned()),
            ..job.clone()
        };
        let first = cluster_transcodes::acquire(&mut connection, &claimed, 60_000)
            .await
            .expect("acquire")
            .expect("pod A wins")
            .fence;
        assert_eq!(first, 1);
        assert!(
            cluster_transcodes::acquire(
                &mut connection,
                &TranscodeJob {
                    owner_instance_id: Some("pod-b".to_owned()),
                    ..job.clone()
                },
                60_000
            )
            .await
            .expect("acquire")
            .is_none(),
            "a live owner keeps the job"
        );

        // The segment marker is a fenced write: the owner's lands, another's does not.
        assert!(
            cluster_transcodes::heartbeat(
                &mut connection,
                "out-1",
                "pod-a",
                first,
                Some(3),
                60_000
            )
            .await
            .expect("heartbeat")
        );
        assert!(
            !cluster_transcodes::heartbeat(
                &mut connection,
                "out-1",
                "pod-b",
                first,
                Some(4),
                60_000
            )
            .await
            .expect("wrong owner")
        );

        // Handoff commits the cursor before the lease is released.
        assert!(
            cluster_transcodes::handoff(&mut connection, "out-1", "pod-a", first, 3, 60_000)
                .await
                .expect("handoff")
        );
        let row = cluster_transcodes::by_id(&mut connection, "out-1")
            .await
            .expect("read")
            .expect("row");
        assert_eq!(row.state, "handoff");
        assert_eq!(row.completed_segment, 3);
        assert!(
            cluster_transcodes::release(&mut connection, "out-1", "pod-a", first)
                .await
                .expect("release")
        );

        // The successor takes over with a higher fence and keeps the cursor.
        let second = cluster_transcodes::acquire(
            &mut connection,
            &TranscodeJob {
                owner_instance_id: Some("pod-b".to_owned()),
                ..job.clone()
            },
            60_000,
        )
        .await
        .expect("acquire")
        .expect("pod B resumes")
        .fence;
        assert!(second > first, "the fence grew");
        assert!(
            !cluster_transcodes::heartbeat(&mut connection, "out-1", "pod-a", first, None, 60_000)
                .await
                .expect("stale")
        );
        let row = cluster_transcodes::by_id(&mut connection, "out-1")
            .await
            .expect("read")
            .expect("row");
        assert_eq!(
            row.completed_segment, 3,
            "the successor resumes at the cursor"
        );
    }

    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    exercise(&sqlite).await;

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    exercise(&test.db).await;
    test.cleanup().await;
}

/// A configuration manager answering the factory default, for the play-state
/// thresholds `save_play_state` reads.
struct UserDataFixedConfig;

#[async_trait::async_trait]
impl ferrofin_traits::configuration::ServerConfigurationManager for UserDataFixedConfig {
    fn application_paths(
        &self,
    ) -> std::sync::Arc<dyn ferrofin_traits::system::ServerApplicationPaths> {
        unreachable!("not used in this test")
    }

    async fn configuration(
        &self,
    ) -> Result<
        std::sync::Arc<ferrofin_model::configuration::ServerConfiguration>,
        ferrofin_traits::error::ServiceError,
    > {
        Ok(std::sync::Arc::new(
            crate::configuration_manager::default_server_configuration(),
        ))
    }

    async fn update_configuration(
        &self,
        _configuration: &ferrofin_model::configuration::ServerConfiguration,
    ) -> Result<(), ferrofin_traits::error::ServiceError> {
        Ok(())
    }

    async fn get_branding(
        &self,
    ) -> Result<ferrofin_model::branding::BrandingOptions, ferrofin_traits::error::ServiceError>
    {
        Ok(ferrofin_model::branding::BrandingOptions::default())
    }

    async fn update_branding(
        &self,
        _branding: &ferrofin_model::branding::BrandingOptions,
    ) -> Result<(), ferrofin_traits::error::ServiceError> {
        Ok(())
    }
}

/// The user-data lifecycle through the manager on either backend: a save
/// (with a retired-key row brought along), likes, a playback start, a
/// progress report, played/unplayed marks reaching the version, a
/// completion report, and the stream-selection reset.
#[allow(clippy::too_many_lines)] // one linear scenario over the manager
async fn exercise_user_data(db: &Database) -> (bool, Option<f64>, bool, bool, i32, i64, bool) {
    use ferrofin_db::store::guid_to_db;
    use ferrofin_model::data::BaseItemKind;
    use ferrofin_model::dto::UpdateUserItemDataDto;
    use ferrofin_traits::library::UserDataManager as _;

    use crate::item_type_lookup::stored_type_name;
    use crate::user_data_manager::{FerrofinUserDataManager, remember_streams};

    let user = uuid::Uuid::from_u128(0xD000);
    let item = uuid::Uuid::from_u128(0xD001);
    let version = uuid::Uuid::from_u128(0xD002);
    // 10 000 seconds, so the half-way report is a resume point, not a finish.
    let runtime: i64 = 10_000 * 10_000_000;

    let mut connection = db.acquire_writer().await.expect("writer");
    let mut clear = Sql::new(r#"DELETE FROM "UserData" WHERE "UserId" = ?"#);
    clear.bind(Value::Text(guid_to_db(user)));
    connection.execute(&clear).await.expect("clear user data");
    for id in [item, version] {
        let mut clear = Sql::new(r#"DELETE FROM "BaseItems" WHERE "Id" = ?"#);
        clear.bind(Value::Text(guid_to_db(id)));
        connection.execute(&clear).await.expect("clear item");
    }
    seed_user(&mut connection, user).await;
    for (id, primary) in [(item, None), (version, Some(item))] {
        let mut insert = Sql::new(
            r#"INSERT INTO "BaseItems"
               ("Id", "IsFolder", "IsInMixedFolder", "IsLocked", "IsMovie", "IsRepeat",
                "IsSeries", "IsVirtualItem", "Type", "RunTimeTicks", "PrimaryVersionId")
               VALUES (?, 0, 0, 0, 0, 0, 0, 0, ?, ?, ?)"#,
        );
        insert
            .bind(Value::Text(guid_to_db(id)))
            .bind(Value::Text(
                stored_type_name(BaseItemKind::Movie)
                    .unwrap_or_default()
                    .to_owned(),
            ))
            .bind(Value::Integer(runtime));
        match primary {
            Some(primary) => insert.bind(Value::Text(guid_to_db(primary))),
            None => insert.bind_typed(Value::Null, "text"),
        };
        connection.execute(&insert).await.expect("item");
    }
    drop(connection);

    let manager =
        FerrofinUserDataManager::new(db.clone(), std::sync::Arc::new(UserDataFixedConfig));
    // A stale row under a retired key: a save must bring it along, not leave
    // the value Jellyfin would read behind.
    crate::user_data_manager::seed_keyed_user_data(db, user, item, "retired-key", false, None)
        .await;

    manager
        .save_user_data(
            user,
            item,
            &UpdateUserItemDataDto {
                is_favorite: Some(true),
                rating: Some(8.0),
                ..UpdateUserItemDataDto::default()
            },
        )
        .await
        .expect("save");

    let mut conn = db.acquire().await.expect("acquire");
    let mut retired = Sql::new(
        r#"SELECT "IsFavorite" FROM "UserData"
           WHERE "ItemId" = ? AND "CustomDataKey" = 'retired-key'"#,
    );
    retired.bind(Value::Text(guid_to_db(item)));
    let retired_favorite = conn
        .fetch_all(&retired)
        .await
        .expect("retired row")
        .first()
        .and_then(|row| row.integer("IsFavorite"))
        .is_some_and(|value| value != 0);
    drop(conn);

    let dto = manager
        .get_user_data_dto(item, user)
        .await
        .expect("dto")
        .expect("dto present");
    assert!(dto.is_favorite, "the favorite was saved");
    assert_eq!(dto.rating, Some(8.0));

    let liked = manager
        .set_likes(user, item, Some(true))
        .await
        .expect("likes");
    assert_eq!(liked.rating, Some(10.0), "a like rates 10");

    manager
        .record_playback_start(user, item)
        .await
        .expect("start");
    let progressed = manager
        .update_play_state(user, item, Some(runtime / 2))
        .await
        .expect("progress");
    assert!(!progressed, "half-way is no completion");
    let dto = manager
        .get_user_data_dto(item, user)
        .await
        .expect("dto")
        .expect("dto present");
    assert_eq!(dto.playback_position_ticks, runtime / 2, "resume kept");
    assert_eq!(dto.play_count, 1, "the start counted once");

    let marked = manager.mark_played(user, item, None).await.expect("mark");
    assert!(marked.played);
    let version_dto = manager
        .get_user_data_dto(version, user)
        .await
        .expect("version dto")
        .expect("version dto present");
    assert!(version_dto.played, "the played mark reached the version");

    let unmarked = manager.mark_unplayed(user, item).await.expect("unmark");
    assert!(!unmarked.played);
    assert_eq!(unmarked.play_count, 0);

    remember_streams(db, user, item, Some(3), Some(4)).await;
    assert_eq!(
        manager
            .get_stream_default_data(item, user)
            .await
            .expect("streams"),
        (Some(3), Some(4))
    );
    manager
        .reset_playback_stream_selections(user, item)
        .await
        .expect("reset selections");
    assert_eq!(
        manager
            .get_stream_default_data(item, user)
            .await
            .expect("streams"),
        (None, None)
    );

    let completed = manager
        .update_play_state(user, item, Some(runtime))
        .await
        .expect("completion");
    assert!(completed, "the end of the runtime completes the play");
    let dto = manager
        .get_user_data_dto(item, user)
        .await
        .expect("dto")
        .expect("dto present");
    assert!(dto.played);
    assert_eq!(dto.playback_position_ticks, 0);

    let batch = manager
        .get_user_data_dtos(&[item, version], user)
        .await
        .expect("batch");
    assert!(batch.contains_key(&item) && batch.contains_key(&version));

    (
        dto.is_favorite,
        dto.rating,
        dto.played,
        retired_favorite,
        dto.play_count,
        dto.playback_position_ticks,
        batch[&version].played,
    )
}

#[tokio::test]
async fn user_data_lifecycle_runs_on_both_backends() {
    let sqlite = Database::connect_in_memory().await.expect("sqlite");
    sqlite.run_migrations().await.expect("migrate");
    let expected = exercise_user_data(&sqlite).await;
    assert_eq!(expected.1, Some(10.0), "the like rating survived the saves");
    assert!(
        expected.2 && expected.3,
        "played, retired row brought along"
    );
    assert_eq!(expected.5, 0, "completion cleared the resume point");

    let Some(test) = PostgresTest::new().await else {
        eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
        return;
    };
    let actual = exercise_user_data(&test.db).await;
    test.cleanup().await;
    assert_eq!(expected, actual, "the user-data lifecycle agrees");
}
