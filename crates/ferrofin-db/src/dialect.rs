//! SQL text that differs between SQLite and PostgreSQL, in one place.
//!
//! Every ported query either stays portable or gets a dialect variant built
//! here, so the differences are named and tested instead of scattered through
//! the repositories (`PG-04` in `docs/investigations/postgres-ha-distributed.md`).

use std::fmt::Write as _;

use crate::backend::DbDialect;
use crate::transfer::Value;

/// Rewrites SQLite's `?` and `?NNN` placeholders to PostgreSQL's `$1`, `$2`, …
///
/// A bare `?` takes the next index; `?NNN` takes `NNN` and moves the counter
/// past it, as SQLite numbers them. Placeholders inside single-quoted strings,
/// double-quoted identifiers, `--` line comments and `/* */` block comments are
/// left alone, and doubled quotes inside a string are handled.
///
/// # Panics
/// Panics on a `?NNN` that does not parse as a non-zero `u32` (an index
/// beyond `u32::MAX`, or `?0`). Hand-written SQL is programmer-written, so a
/// malformed placeholder fails loud instead of silently binding the wrong
/// parameter.
///
/// # Examples
///
/// ```
/// # use ferrofin_db::dialect::postgres_placeholders;
/// assert_eq!(
///     postgres_placeholders(r#"SELECT * FROM "T" WHERE "A" = ? AND "B" = ?"#),
///     r#"SELECT * FROM "T" WHERE "A" = $1 AND "B" = $2"#
/// );
/// assert_eq!(postgres_placeholders("SELECT '?' , ?"), "SELECT '?' , $1");
/// ```
#[must_use]
pub fn postgres_placeholders(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len() + 8);
    let mut chars = sql.chars().peekable();
    let mut next = 1u32;

    while let Some(c) = chars.next() {
        match c {
            '\'' => {
                out.push('\'');
                while let Some(x) = chars.next() {
                    out.push(x);
                    if x == '\'' {
                        if chars.peek() == Some(&'\'') {
                            if let Some(escaped) = chars.next() {
                                out.push(escaped);
                            }
                        } else {
                            break;
                        }
                    }
                }
            }
            '"' => {
                out.push('"');
                while let Some(x) = chars.next() {
                    out.push(x);
                    if x == '"' {
                        if chars.peek() == Some(&'"') {
                            if let Some(escaped) = chars.next() {
                                out.push(escaped);
                            }
                        } else {
                            break;
                        }
                    }
                }
            }
            '-' if chars.peek() == Some(&'-') => {
                out.push('-');
                for x in chars.by_ref() {
                    out.push(x);
                    if x == '\n' {
                        break;
                    }
                }
            }
            '/' if chars.peek() == Some(&'*') => {
                out.push('/');
                let mut previous = '\0';
                for x in chars.by_ref() {
                    out.push(x);
                    if previous == '*' && x == '/' {
                        break;
                    }
                    previous = x;
                }
            }
            '?' => {
                let mut digits = String::new();
                while let Some(d) = chars.peek().filter(|d| d.is_ascii_digit()) {
                    digits.push(*d);
                    chars.next();
                }
                let index = if digits.is_empty() {
                    next
                } else {
                    // Hand-written SQL is programmer-written: a placeholder
                    // that does not parse (or is ?0, which PostgreSQL has no
                    // $0 for) must fail loud here rather than silently bind
                    // the wrong parameter.
                    match digits.parse::<u32>() {
                        Ok(0) => panic!("invalid placeholder ?{digits} in SQL: {sql}"),
                        Ok(index) => index,
                        Err(error) => {
                            panic!("invalid placeholder ?{digits} in SQL: {sql}: {error}")
                        }
                    }
                };
                let _ = write!(out, "${index}");
                next = index.saturating_add(1);
            }
            _ => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::{
        Sql, insert_or_ignore, json_array_each, json_array_values, json_list_has,
        json_list_without, nocase, now_ms, postgres_placeholders, random_sql,
    };
    use crate::backend::DbDialect;
    use crate::transfer::Value;

    #[test]
    fn bare_placeholders_are_numbered_in_order() {
        assert_eq!(
            postgres_placeholders(r#"SELECT * FROM "T" WHERE "A" = ? AND "B" = ?"#),
            r#"SELECT * FROM "T" WHERE "A" = $1 AND "B" = $2"#
        );
    }

    #[test]
    fn explicit_indices_are_kept_and_move_the_counter() {
        assert_eq!(
            postgres_placeholders("A = ?1 AND B = ?1 AND C = ?"),
            "A = $1 AND B = $1 AND C = $2"
        );
        assert_eq!(
            postgres_placeholders("A = ? AND B = ?3 AND C = ?"),
            "A = $1 AND B = $3 AND C = $4"
        );
    }

    #[test]
    #[should_panic(expected = "invalid placeholder ?9999999999 in SQL: A = ?9999999999")]
    fn placeholder_beyond_u32_panics_instead_of_binding_the_wrong_parameter() {
        let _ = postgres_placeholders("A = ?9999999999");
    }

    #[test]
    #[should_panic(expected = "invalid placeholder ?0 in SQL: A = ?0")]
    fn zero_placeholder_panics() {
        let _ = postgres_placeholders("A = ?0");
    }

    #[test]
    fn largest_placeholder_saturates_the_counter_instead_of_overflowing() {
        assert_eq!(
            postgres_placeholders("A = ?4294967295 AND B = ?"),
            "A = $4294967295 AND B = $4294967295"
        );
    }

    #[test]
    fn question_marks_in_strings_identifiers_and_comments_are_left_alone() {
        assert_eq!(postgres_placeholders("SELECT '?', ?"), "SELECT '?', $1");
        assert_eq!(
            postgres_placeholders("SELECT 'it''s ?', ?"),
            "SELECT 'it''s ?', $1"
        );
        assert_eq!(
            postgres_placeholders(r#"SELECT "a?b", ?"#),
            r#"SELECT "a?b", $1"#
        );
        assert_eq!(
            postgres_placeholders("-- why ?\nSELECT ?"),
            "-- why ?\nSELECT $1"
        );
        assert_eq!(
            postgres_placeholders("/* ? */ SELECT ?"),
            "/* ? */ SELECT $1"
        );
    }

    #[test]
    fn text_without_placeholders_is_unchanged() {
        let sql = r#"SELECT "Name" FROM "Peoples" WHERE "Id" = 'x'"#;
        assert_eq!(postgres_placeholders(sql), sql);
    }

    #[test]
    fn unicode_is_preserved() {
        assert_eq!(
            postgres_placeholders("SELECT 'héllo 🌍', ?"),
            "SELECT 'héllo 🌍', $1"
        );
    }
    #[test]
    fn sql_renders_placeholders_per_dialect() {
        let mut sql = Sql::new("SELECT * FROM \"T\" WHERE \"A\" = ? AND \"B\" = ?");
        sql.bind(Value::Integer(1));
        sql.bind(Value::Text("x".to_owned()));
        assert_eq!(
            sql.render(DbDialect::Sqlite),
            "SELECT * FROM \"T\" WHERE \"A\" = ? AND \"B\" = ?"
        );
        assert_eq!(
            sql.render(DbDialect::Postgres),
            "SELECT * FROM \"T\" WHERE \"A\" = $1 AND \"B\" = $2"
        );
        assert_eq!(sql.binds().len(), 2);
        assert_eq!(sql.text(), sql.render(DbDialect::Sqlite));
    }

    #[test]
    fn sql_dialect_defaults_to_sqlite_until_named() {
        assert_eq!(Sql::new("SELECT 1").dialect(), DbDialect::Sqlite);
        assert_eq!(Sql::default().dialect(), DbDialect::Sqlite);
        assert_eq!(
            Sql::new("SELECT 1")
                .with_dialect(DbDialect::Postgres)
                .dialect(),
            DbDialect::Postgres
        );
    }

    #[test]
    fn nocase_is_ascii_only_on_both_dialects() {
        assert_eq!(
            nocase("\"Name\"", DbDialect::Sqlite),
            "\"Name\" COLLATE NOCASE"
        );
        // The PostgreSQL form folds A-Z and nothing else: É, İ and ß stay.
        let pg = nocase("\"Name\"", DbDialect::Postgres);
        assert!(pg.starts_with("translate("), "{pg}");
        assert!(pg.contains("'ABCDEFGHIJKLMNOPQRSTUVWXYZ'"), "{pg}");
        assert!(!pg.contains("lower("), "{pg}");
    }

    #[test]
    fn now_ms_is_each_dialects_database_clock() {
        assert_eq!(
            now_ms(DbDialect::Sqlite),
            "CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)"
        );
        assert_eq!(
            now_ms(DbDialect::Postgres),
            "(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint"
        );
    }

    #[test]
    fn random_sql_is_each_dialects_draw() {
        assert_eq!(random_sql(DbDialect::Sqlite), "ferrofin_random()");
        assert_eq!(random_sql(DbDialect::Postgres), "random()");
    }

    #[test]
    fn json_and_insert_fragments() {
        assert_eq!(json_array_each("?1", DbDialect::Sqlite), "json_each(?1)");
        // Fragments keep SQLite's placeholder spelling; Sql::render rewrites it.
        assert_eq!(
            json_array_each("?1", DbDialect::Postgres),
            "jsonb_array_elements_text(?1::jsonb)"
        );
        assert_eq!(
            insert_or_ignore("INTO \"T\" (\"A\") VALUES (?)", DbDialect::Sqlite),
            "INSERT OR IGNORE INTO \"T\" (\"A\") VALUES (?)"
        );
        assert_eq!(
            insert_or_ignore("INTO \"T\" (\"A\") VALUES ($1)", DbDialect::Postgres),
            "INSERT INTO \"T\" (\"A\") VALUES ($1) ON CONFLICT DO NOTHING"
        );
    }

    #[test]
    fn json_array_values_casts_only_on_postgres() {
        assert_eq!(
            json_array_values("?1", DbDialect::Sqlite, "bigint"),
            "SELECT value FROM json_each(?1)"
        );
        assert_eq!(
            json_array_values("?1", DbDialect::Postgres, "bigint"),
            "SELECT value::bigint FROM jsonb_array_elements_text(?1::jsonb)"
        );
    }
    #[test]
    fn json_list_fragments_keep_each_dialect() {
        assert!(json_list_without("\"Ids\"", "?1", DbDialect::Sqlite).contains("json_each"));
        assert!(
            json_list_without("\"Ids\"", "?1", DbDialect::Postgres)
                .contains("jsonb_array_elements_text")
        );
        assert!(json_list_has("\"Ids\"", "?1", DbDialect::Sqlite).starts_with("EXISTS"));
        assert!(
            json_list_has("\"Ids\"", "?1", DbDialect::Postgres)
                .contains("jsonb_array_elements_text")
        );
    }
}

/// A statement under construction: SQLite-spelled text and its bound values.
///
/// Rendering for PostgreSQL rewrites only the placeholders; a construct whose
/// *shape* differs takes a fragment from this module instead.
#[derive(Debug, Clone, PartialEq)]
pub struct Sql {
    text: String,
    binds: Vec<Bind>,
    dialect: DbDialect,
}

impl Default for Sql {
    fn default() -> Self {
        Self {
            text: String::new(),
            binds: Vec::new(),
            dialect: DbDialect::Sqlite,
        }
    }
}

/// One bound parameter: its value, and for PostgreSQL the type it takes (needed
/// for NULL, whose type PostgreSQL fixes at parse time).
#[derive(Debug, Clone, PartialEq)]
pub struct Bind {
    /// The value.
    pub value: Value,
    /// The PostgreSQL type, when the value does not imply one.
    pub pg_type: Option<&'static str>,
}

impl Sql {
    /// Starts with `text`.
    #[must_use]
    pub fn new(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            binds: Vec::new(),
            dialect: DbDialect::Sqlite,
        }
    }

    /// Names the backend this statement is spelled for, so a shared builder
    /// pushing into it can branch dialect-specific fragments
    /// ([`Sql::dialect`]). Unnamed statements report SQLite.
    #[must_use]
    pub fn with_dialect(mut self, dialect: DbDialect) -> Self {
        self.dialect = dialect;
        self
    }

    /// The backend this statement is spelled for: SQLite unless
    /// [`Sql::with_dialect`] named another.
    #[must_use]
    pub fn dialect(&self) -> DbDialect {
        self.dialect
    }

    /// Appends `fragment`.
    pub fn push(&mut self, fragment: impl AsRef<str>) -> &mut Self {
        self.text.push_str(fragment.as_ref());
        self
    }

    /// Appends one bound value.
    pub fn bind(&mut self, value: Value) -> &mut Self {
        self.binds.push(Bind {
            value,
            pg_type: None,
        });
        self
    }

    /// Appends one bound value with the PostgreSQL type it takes (needed for
    /// NULL).
    pub fn bind_typed(&mut self, value: Value, pg_type: &'static str) -> &mut Self {
        self.binds.push(Bind {
            value,
            pg_type: Some(pg_type),
        });
        self
    }

    /// The SQLite-spelled text.
    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }

    /// The bound values, in placeholder order.
    #[must_use]
    pub fn binds(&self) -> &[Bind] {
        &self.binds
    }

    /// The text as `dialect` spells it.
    #[must_use]
    pub fn render(&self, dialect: DbDialect) -> String {
        match dialect {
            DbDialect::Sqlite => self.text.clone(),
            DbDialect::Postgres => postgres_placeholders(&self.text),
        }
    }

    /// Appends a bind as it was recorded, its PostgreSQL type included.
    pub fn bind_recorded(&mut self, bind: Bind) -> &mut Self {
        self.binds.push(bind);
        self
    }

    /// The text and its values.
    #[must_use]
    pub fn into_parts(self) -> (String, Vec<Bind>) {
        (self.text, self.binds)
    }
}

/// The database clock, in milliseconds since the Unix epoch, as an SQL
/// expression.
///
/// Every lease, heartbeat and expiry column is written and compared with this,
/// never with a process clock: a pod's wall clock may be skewed, the database's
/// is the one every pod shares (HA-15). PostgreSQL uses `clock_timestamp()`,
/// the clock at statement execution (not `now()`, fixed for the transaction);
/// SQLite derives the same instant from `julianday('now')` (UTC).
#[must_use]
pub fn now_ms(dialect: DbDialect) -> &'static str {
    match dialect {
        DbDialect::Sqlite => "CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)",
        DbDialect::Postgres => "(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint",
    }
}

/// The ASCII-only case-insensitive form of `column`.
///
/// SQLite's `NOCASE` folds `A-Z` only. PostgreSQL's `lower` follows the
/// database's locale, so it is not used: `translate` spells the same ASCII
/// folding out and cannot depend on the locale (`PG-10`).
#[must_use]
pub fn nocase(column: &str, dialect: DbDialect) -> String {
    match dialect {
        DbDialect::Sqlite => format!("{column} COLLATE NOCASE"),
        DbDialect::Postgres => format!(
            "translate({column}, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz')"
        ),
    }
}

/// The SQL expression for a per-row random draw.
///
/// SQLite sorts by [`ferrofin_random`](crate::sqlite_random::RANDOM_SQL_EXPR),
/// Ferrofin's thread-local replacement for `RANDOM()` (whose process-wide PRNG
/// mutex collapses under concurrent ordered scans); PostgreSQL's `random()` is
/// already per-backend and doubles as the same uniform draw.
#[must_use]
pub fn random_sql(dialect: DbDialect) -> &'static str {
    match dialect {
        DbDialect::Sqlite => crate::sqlite_random::RANDOM_SQL_EXPR,
        DbDialect::Postgres => "random()",
    }
}

/// The row expansion of a JSON array bind, as a `value` column.
///
/// SQLite uses `json_each` (which also walks objects), PostgreSQL
/// `jsonb_array_elements_text`, whose column is also named `value` and whose
/// elements are text, as `json_each` returns them (plain `jsonb_array_elements`
/// returns `jsonb`, which does not compare with a text column). The placeholder
/// keeps SQLite's spelling: [`Sql::render`] rewrites it.
#[must_use]
pub fn json_array_each(placeholder: &str, dialect: DbDialect) -> String {
    match dialect {
        DbDialect::Sqlite => format!("json_each({placeholder})"),
        DbDialect::Postgres => format!("jsonb_array_elements_text({placeholder}::jsonb)"),
    }
}

/// A subquery yielding the elements of a JSON array bind as `pg_type`.
///
/// SQLite's `json_each` keeps JSON's own types (numbers stay integers), so only
/// PostgreSQL needs the cast: its text expansion would otherwise compare as
/// text against an integer column.
#[must_use]
pub fn json_array_values(placeholder: &str, dialect: DbDialect, pg_type: &str) -> String {
    match dialect {
        DbDialect::Sqlite => format!("SELECT value FROM json_each({placeholder})"),
        DbDialect::Postgres => {
            format!("SELECT value::{pg_type} FROM jsonb_array_elements_text({placeholder}::jsonb)")
        }
    }
}

/// The JSON array stored in `column` without the elements of the JSON array
/// bind `placeholder`, as JSON text.
#[must_use]
pub fn json_list_without(column: &str, placeholder: &str, dialect: DbDialect) -> String {
    match dialect {
        DbDialect::Sqlite => format!(
            "(SELECT coalesce(json_group_array(e.value), '[]') FROM json_each({column}) e \
             WHERE e.value NOT IN (SELECT value FROM json_each({placeholder})))"
        ),
        DbDialect::Postgres => format!(
            "coalesce((SELECT json_agg(e.value) FROM jsonb_array_elements_text({column}::jsonb) AS e(value) \
             WHERE e.value NOT IN (SELECT value FROM jsonb_array_elements_text({placeholder}::jsonb))), '[]'::json)"
        ),
    }
}

/// Whether the JSON array stored in `column` shares an element with the JSON
/// array bind `placeholder`.
#[must_use]
pub fn json_list_has(column: &str, placeholder: &str, dialect: DbDialect) -> String {
    match dialect {
        DbDialect::Sqlite => format!(
            "EXISTS (SELECT 1 FROM json_each({column}) e \
             WHERE e.value IN (SELECT value FROM json_each({placeholder})))"
        ),
        DbDialect::Postgres => format!(
            "EXISTS (SELECT 1 FROM jsonb_array_elements_text({column}::jsonb) AS e(value) \
             WHERE e.value IN (SELECT value FROM jsonb_array_elements_text({placeholder}::jsonb)))"
        ),
    }
}

/// An insert that ignores a conflicting row.
///
/// `body` is everything after the verb: `INTO "T" ("A") VALUES (?)`.
#[must_use]
pub fn insert_or_ignore(body: &str, dialect: DbDialect) -> String {
    match dialect {
        DbDialect::Sqlite => format!("INSERT OR IGNORE {body}"),
        DbDialect::Postgres => format!("INSERT {body} ON CONFLICT DO NOTHING"),
    }
}
