//! `FromRow` struct for the `ActivityLogs` table — server activity entries.
//!
//! Mirrors the `ActivityLogs` table one-to-one (see `migrations/0001_initial.sql`),
//! following the [module conventions](crate::entities): the `TEXT` `Guid`
//! columns stay [`String`] (callers parse them into `Uuid`), the
//! `TEXT` `DateTime` column becomes [`DateTime<Utc>`](chrono::DateTime), and the
//! `LogSeverity` enum discriminant is kept as an [`i32`].

use chrono::{DateTime, Utc};

/// A row of the `ActivityLogs` table — one recorded server activity entry.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
#[sqlx(rename_all = "PascalCase")]
pub struct ActivityLogEntity {
    /// Surrogate primary key (`Id`).
    pub id: i64,
    /// When the entry was created (`DateCreated`).
    pub date_created: DateTime<Utc>,
    /// The associated item id, hyphen-free `Guid` string if present (`ItemId`).
    pub item_id: Option<String>,
    /// The log severity discriminant (`LogSeverity`, → `LogLevel`).
    pub log_severity: i32,
    /// The entry name (`Name`).
    pub name: String,
    /// The long-form overview (`Overview`), if any.
    pub overview: Option<String>,
    /// The optimistic-concurrency token (`RowVersion`).
    pub row_version: i64,
    /// The short-form overview (`ShortOverview`), if any.
    pub short_overview: Option<String>,
    /// The entry type key (`Type`).
    #[sqlx(rename = "Type")]
    pub type_: String,
    /// The associated user's `Guid`, hyphenated (`UserId`).
    pub user_id: String,
}

impl ActivityLogEntity {
    /// Hydrates one row read from either backend (the neutral
    /// [`DbRow`](crate::executor::DbRow)).
    #[must_use]
    pub fn from_db_row(row: &crate::executor::DbRow) -> Self {
        Self {
            id: row.integer("Id").unwrap_or_default(),
            date_created: crate::store::opt_datetime_from_db(row.text("DateCreated"))
                .unwrap_or(chrono::DateTime::UNIX_EPOCH),
            item_id: row.text("ItemId").map(str::to_owned),
            log_severity: row
                .integer("LogSeverity")
                .and_then(|value| i32::try_from(value).ok())
                .unwrap_or_default(),
            name: row.text("Name").unwrap_or_default().to_owned(),
            overview: row.text("Overview").map(str::to_owned),
            row_version: row.integer("RowVersion").unwrap_or_default(),
            short_overview: row.text("ShortOverview").map(str::to_owned),
            type_: row.text("Type").unwrap_or_default().to_owned(),
            user_id: row.text("UserId").unwrap_or_default().to_owned(),
        }
    }
}
