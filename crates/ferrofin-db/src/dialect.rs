//! SQL text that differs between SQLite and PostgreSQL, in one place.
//!
//! Every ported query either stays portable or gets a dialect variant built
//! here, so the differences are named and tested instead of scattered through
//! the repositories (`PG-04` in `docs/investigations/postgres-ha-distributed.md`).

use std::fmt::Write as _;

/// Rewrites SQLite's `?` and `?NNN` placeholders to PostgreSQL's `$1`, `$2`, …
///
/// A bare `?` takes the next index; `?NNN` takes `NNN` and moves the counter
/// past it, as SQLite numbers them. Placeholders inside single-quoted strings,
/// double-quoted identifiers, `--` line comments and `/* */` block comments are
/// left alone, and doubled quotes inside a string are handled.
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
                    digits.parse::<u32>().unwrap_or(next)
                };
                let _ = write!(out, "${index}");
                next = index + 1;
            }
            _ => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::postgres_placeholders;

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
}
