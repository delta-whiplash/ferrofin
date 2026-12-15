//! The `AccessSchedules` table — a user's allowed viewing windows.
//!
//! Port of the `User.AccessSchedules` navigation `UserManager.UpdatePolicyAsync`
//! clears and refills, and `GetUserDto` reads back.

use ferrofin_db::Database;
use ferrofin_db::dialect::Sql;
use ferrofin_db::executor::{DbExec, DbRow};
use ferrofin_db::transfer::Value;
use ferrofin_model::users::{AccessSchedule, DynamicDayOfWeek};
use ferrofin_traits::error::ServiceError;
use uuid::Uuid;

use crate::db_error::db_err;

/// Reads a user's access schedules.
///
/// `user_id` is the stored `Guid` text used for the lookup; `uid` is that same
/// id already parsed by the caller, so the emitted `AccessSchedule.UserId`
/// cannot silently become the nil GUID.
///
/// # Errors
///
/// Returns a backend error when the query fails.
pub async fn list(
    executor: &mut dyn DbExec,
    user_id: &str,
    uid: Uuid,
) -> Result<Vec<AccessSchedule>, ServiceError> {
    let mut sql = Sql::new(
        r#"SELECT "Id", "DayOfWeek", "StartHour", "EndHour"
           FROM "AccessSchedules" WHERE "UserId" = ?1"#,
    );
    sql.bind(Value::Text(user_id.to_owned()));
    let rows = executor
        .fetch_all(&sql)
        .await
        .map_err(|e| db_err(e.into()))?;
    Ok(rows
        .iter()
        .map(|row| AccessSchedule {
            id: row
                .integer("Id")
                .and_then(|v| i32::try_from(v).ok())
                .unwrap_or(i32::MAX),
            user_id: uid,
            day_of_week: day_from_i32(
                i32::try_from(row.integer("DayOfWeek").unwrap_or_default()).unwrap_or_default(),
            ),
            start_hour: real_column(row, "StartHour"),
            end_hour: real_column(row, "EndHour"),
        })
        .collect())
}

/// `user.AccessSchedules.Clear()` + re-add: replaces a user's schedule rows in
/// one transaction.
///
/// # Errors
///
/// Returns a backend error when a statement fails.
pub async fn replace(
    db: &Database,
    user_id: &str,
    schedules: &[AccessSchedule],
) -> Result<(), ServiceError> {
    let mut tx = db.begin().await.map_err(|e| db_err(e.into()))?;
    replace_tx(&mut tx, user_id, schedules).await?;
    tx.commit().await.map_err(|e| db_err(e.into()))
}

/// [`replace`] inside a caller-owned transaction (the policy update writes the
/// user's columns, permissions, schedules and preferences as one unit).
///
/// # Errors
///
/// Returns a backend error when a statement fails.
pub async fn replace_tx(
    executor: &mut dyn DbExec,
    user_id: &str,
    schedules: &[AccessSchedule],
) -> Result<(), ServiceError> {
    let mut delete = Sql::new(r#"DELETE FROM "AccessSchedules" WHERE "UserId" = ?1"#);
    delete.bind(Value::Text(user_id.to_owned()));
    executor
        .execute(&delete)
        .await
        .map_err(|e| db_err(e.into()))?;
    for schedule in schedules {
        let mut insert = Sql::new(
            r#"INSERT INTO "AccessSchedules" ("DayOfWeek", "StartHour", "EndHour", "UserId")
               VALUES (?1, ?2, ?3, ?4)"#,
        );
        insert.bind(Value::Integer(i64::from(day_to_i32(schedule.day_of_week))));
        insert.bind(Value::Real(schedule.start_hour));
        insert.bind(Value::Real(schedule.end_hour));
        insert.bind(Value::Text(user_id.to_owned()));
        executor
            .execute(&insert)
            .await
            .map_err(|e| db_err(e.into()))?;
    }
    Ok(())
}

/// A REAL column read from a neutral row: `Real` on both backends, with an
/// integer spelling (a whole hour stored as `10` rather than `10.0`) still
/// reading as that hour.
#[allow(clippy::cast_precision_loss)] // a whole hour is exact in f64
fn real_column(row: &DbRow, name: &str) -> f64 {
    match row.get(name) {
        Some(Value::Real(v)) => *v,
        Some(Value::Integer(v)) => *v as f64,
        _ => 0.0,
    }
}

/// Maps a stored `DayOfWeek` discriminant to its [`DynamicDayOfWeek`].
#[must_use]
pub fn day_from_i32(value: i32) -> DynamicDayOfWeek {
    DynamicDayOfWeek::from_json_value(value)
}

/// The stored `DayOfWeek` discriminant of a [`DynamicDayOfWeek`] (the inverse
/// of [`day_from_i32`]).
#[must_use]
pub fn day_to_i32(day: DynamicDayOfWeek) -> i32 {
    day.json_value()
}

#[cfg(test)]
mod tests {
    use super::{day_from_i32, day_to_i32, list, replace_tx};
    use ferrofin_db::Database;
    use ferrofin_db::dialect::Sql;
    use ferrofin_db::executor::DbExec as _;
    use ferrofin_db::transfer::Value;
    use ferrofin_model::users::{AccessSchedule, DynamicDayOfWeek};
    use uuid::Uuid;

    #[test]
    fn day_discriminants_round_trip() {
        for (i, day) in [
            DynamicDayOfWeek::Sunday,
            DynamicDayOfWeek::Monday,
            DynamicDayOfWeek::Tuesday,
            DynamicDayOfWeek::Wednesday,
            DynamicDayOfWeek::Thursday,
            DynamicDayOfWeek::Friday,
            DynamicDayOfWeek::Saturday,
            DynamicDayOfWeek::Everyday,
            DynamicDayOfWeek::Weekday,
            DynamicDayOfWeek::Weekend,
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(day_to_i32(day), i32::try_from(i).unwrap());
            assert_eq!(day_from_i32(day_to_i32(day)), day);
        }
    }

    /// What one backend observed, to compare SQLite against PostgreSQL.
    /// `AccessSchedule.id` is zeroed (identity allocation is backend-owned)
    /// and rows are sorted (neither backend promises a scan order).
    #[derive(Debug, PartialEq)]
    struct ScheduleObservations {
        after_replace: Vec<AccessSchedule>,
        unscheduled: Vec<AccessSchedule>,
        integer_hour: Vec<AccessSchedule>,
    }

    /// Inserts one `Users` row through the neutral executor (the
    /// `test_support::seed_user` fixture is SQLite-pool-only), so the
    /// `AccessSchedules` foreign key is satisfied on both backends.
    async fn seed_user_neutral(db: &Database, id: Uuid, username: &str) {
        let mut conn = db.acquire().await.expect("acquire");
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
        sql.bind(Value::Text(ferrofin_db::store::guid_to_db(id)));
        sql.bind(Value::Text(username.to_owned()));
        sql.bind(Value::Text(
            ferrofin_util::string_extensions::upper_invariant(username),
        ));
        conn.execute(&sql).await.expect("insert user");
    }

    /// Normalizes ids to zero and orders rows by day, then start hour.
    fn normalized(mut schedules: Vec<AccessSchedule>) -> Vec<AccessSchedule> {
        for schedule in &mut schedules {
            schedule.id = 0;
        }
        schedules.sort_by_key(|s| (day_to_i32(s.day_of_week), s.start_hour.to_bits()));
        schedules
    }

    /// `list` on a fresh neutral connection, released before any other
    /// `Database` call (the in-memory pool has one connection).
    async fn list_on(db: &Database, user: &str, uid: Uuid) -> Vec<AccessSchedule> {
        let mut conn = db.acquire().await.expect("acquire");
        normalized(list(&mut conn, user, uid).await.expect("list schedules"))
    }

    /// The exercise both backends run: replace two schedules for one user on
    /// a neutral transaction and read them back beside an unscheduled user,
    /// then store a whole-hour row with integer literals and read it back.
    async fn exercise_schedules(db: &Database) -> ScheduleObservations {
        let scheduled_id = Uuid::from_u128(0x11CE_2001);
        let unscheduled_id = Uuid::from_u128(0x11CE_2002);
        seed_user_neutral(db, scheduled_id, "scheduled").await;
        seed_user_neutral(db, unscheduled_id, "unscheduled").await;
        let scheduled_user = ferrofin_db::store::guid_to_db(scheduled_id);
        let unscheduled_user = ferrofin_db::store::guid_to_db(unscheduled_id);

        let schedules = [
            AccessSchedule {
                day_of_week: DynamicDayOfWeek::Weekend,
                start_hour: 10.0,
                end_hour: 12.25,
                ..Default::default()
            },
            AccessSchedule {
                day_of_week: DynamicDayOfWeek::Monday,
                start_hour: 9.5,
                end_hour: 17.0,
                ..Default::default()
            },
        ];
        {
            let mut tx = db.begin().await.expect("begin");
            replace_tx(&mut tx, &scheduled_user, &schedules)
                .await
                .expect("replace schedules");
            tx.commit().await.expect("commit");
        }
        let after_replace = list_on(db, &scheduled_user, scheduled_id).await;
        let unscheduled = list_on(db, &unscheduled_user, unscheduled_id).await;

        {
            let mut conn = db.acquire().await.expect("acquire");
            let mut insert = Sql::new(
                r#"INSERT INTO "AccessSchedules" ("DayOfWeek", "StartHour", "EndHour", "UserId")
                   VALUES (?1, ?2, ?3, ?4)"#,
            );
            // Whole hours bound as integers, as a row an older writer stored
            // may carry: the read must still see 9.0 and 12.0.
            insert.bind(Value::Integer(2));
            insert.bind(Value::Integer(9));
            insert.bind(Value::Integer(12));
            insert.bind(Value::Text(unscheduled_user.clone()));
            conn.execute(&insert)
                .await
                .expect("insert integer-hour row");
        }
        let integer_hour = list_on(db, &unscheduled_user, unscheduled_id).await;

        ScheduleObservations {
            after_replace,
            unscheduled,
            integer_hour,
        }
    }

    /// The access-schedule round trip runs identically on SQLite and
    /// PostgreSQL.
    #[tokio::test]
    async fn access_schedules_run_on_both_backends() {
        use sqlx::Connection as _;
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT_SCHEMA: AtomicU64 = AtomicU64::new(0);

        let sqlite = crate::test_support::test_db().await;
        let expected = exercise_schedules(&sqlite).await;
        assert_eq!(
            expected.after_replace,
            [
                AccessSchedule {
                    day_of_week: DynamicDayOfWeek::Monday,
                    start_hour: 9.5,
                    end_hour: 17.0,
                    user_id: Uuid::from_u128(0x11CE_2001),
                    ..Default::default()
                },
                AccessSchedule {
                    day_of_week: DynamicDayOfWeek::Weekend,
                    start_hour: 10.0,
                    end_hour: 12.25,
                    user_id: Uuid::from_u128(0x11CE_2001),
                    ..Default::default()
                },
            ],
            "replace_tx rows read back with their days and hours"
        );
        assert!(
            expected.unscheduled.is_empty(),
            "a user with no schedules lists none"
        );
        assert_eq!(
            expected.integer_hour,
            [AccessSchedule {
                day_of_week: DynamicDayOfWeek::Tuesday,
                start_hour: 9.0,
                end_hour: 12.0,
                user_id: Uuid::from_u128(0x11CE_2002),
                ..Default::default()
            }],
            "integer-stored whole hours read back as reals"
        );

        let Ok(url) = std::env::var("FERROFIN_TEST_DATABASE_URL") else {
            eprintln!("FERROFIN_TEST_DATABASE_URL is unset; skipping the PostgreSQL leg");
            return;
        };
        let schema = format!(
            "accessched_{}_{}",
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
        let actual = exercise_schedules(&pg_db).await;
        drop(pg_db);
        admin
            .execute(&Sql::new(format!("DROP SCHEMA \"{schema}\" CASCADE")))
            .await
            .ok();
        assert_eq!(expected, actual, "the access-schedule round trip agrees");
    }
}
