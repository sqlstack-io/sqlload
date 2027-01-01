//! The `$1`, `$2` placeholders a statement uses, and the one statement a query runs.

use crate::query::errors::QueryError;

/// How a warehouse's SQL quotes strings and names and writes comments, which decides where a `$n` placeholder or a `;` can stand.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Lexing {
    /// Postgres and DuckDB: a doubled quote stands for itself, `E'…'` strings take backslash escapes, comments nest, and `$tag$ … $tag$` quotes a body.
    Postgres,
    /// BigQuery's GoogleSQL: backslash escapes in strings and backtick-quoted names, `'''…'''` and `"""…"""` strings, `#` line comments, and comments that don't nest.
    GoogleSql,
    /// Databricks SQL: backslash escapes in strings, except in `r'…'` raw strings, backtick-quoted names with a doubled backtick standing for itself, and comments that nest.
    Databricks,
}

/// The highest `$n` placeholder `sql` uses outside its strings, quoted names, comments and dollar-quoted bodies; 0 for none.
pub(crate) fn highest_placeholder(sql: &str, lexing: Lexing) -> usize {
    let bytes = sql.as_bytes();
    let mut highest = 0;
    let mut at = 0;
    while at < bytes.len() {
        if let Some(end) = skipped_end(bytes, at, lexing) {
            at = end;
            continue;
        }
        let digits = placeholder_digits(bytes, at);
        if digits > 0 {
            let number = &sql[at + 1..at + 1 + digits];
            highest = highest.max(number.parse().unwrap_or(usize::MAX));
        }
        at += 1 + digits;
    }
    highest
}

/// `sql` with each `$n` placeholder outside its strings, quoted names and comments replaced by `name(n)`, such as `@p1` on BigQuery.
pub(crate) fn renamed(sql: &str, lexing: Lexing, name: impl Fn(usize) -> String) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let (mut at, mut copied) = (0, 0);
    while at < bytes.len() {
        if let Some(end) = skipped_end(bytes, at, lexing) {
            at = end;
            continue;
        }
        let digits = placeholder_digits(bytes, at);
        if digits > 0 {
            out.push_str(&sql[copied..at]);
            out.push_str(&name(
                sql[at + 1..at + 1 + digits].parse().unwrap_or(usize::MAX),
            ));
            copied = at + 1 + digits;
        }
        at += 1 + digits;
    }
    out.push_str(&sql[copied..]);
    out
}

/// `sql` as the one statement it holds, without the `;` that may end it; refused when another statement follows that `;`.
pub(crate) fn one_statement(sql: &str, lexing: Lexing) -> Result<&str, QueryError> {
    let bytes = sql.as_bytes();
    let mut at = 0;
    while at < bytes.len() {
        if let Some(end) = skipped_end(bytes, at, lexing) {
            at = end;
            continue;
        }
        if bytes[at] == b';' {
            return match only_comments_after(bytes, at + 1, lexing) {
                true => Ok(&sql[..at]),
                false => Err(QueryError::Sql {
                    message: "a query runs one statement, and this SQL holds more than one"
                        .to_owned(),
                    code: None,
                }),
            };
        }
        at += 1;
    }
    Ok(sql)
}

/// The statement's first keyword, upper-cased, past whitespace, comments and opening parentheses; `None` when it starts with anything else, such as a string.
pub(crate) fn first_keyword(sql: &str, lexing: Lexing) -> Option<String> {
    let bytes = sql.as_bytes();
    let mut at = 0;
    while at < bytes.len() {
        match bytes[at] {
            byte if byte.is_ascii_whitespace() || byte == b'(' => at += 1,
            b'-' | b'/' | b'#' => at = skipped_end(bytes, at, lexing)?,
            byte if is_word(byte) => {
                let end = bytes[at..]
                    .iter()
                    .position(|byte| !is_word(*byte))
                    .map_or(bytes.len(), |length| at + length);
                return Some(sql[at..end].to_ascii_uppercase());
            }
            _ => return None,
        }
    }
    None
}

/// Whether only whitespace, comments and further `;` follow `start`.
fn only_comments_after(bytes: &[u8], start: usize, lexing: Lexing) -> bool {
    let mut at = start;
    while at < bytes.len() {
        match bytes[at] {
            b'-' | b'/' | b'#' if skipped_end(bytes, at, lexing).is_some() => {
                at = skipped_end(bytes, at, lexing).unwrap_or(bytes.len());
            }
            byte if byte.is_ascii_whitespace() || byte == b';' => at += 1,
            _ => return false,
        }
    }
    true
}

/// Just past the string, quoted name, comment or dollar-quoted body starting at `at`; `None` when none starts there.
fn skipped_end(bytes: &[u8], at: usize, lexing: Lexing) -> Option<usize> {
    match (bytes[at], lexing) {
        (b'\'' | b'"', Lexing::Postgres) => Some(quoted_end(bytes, at, bytes[at])),
        (b'\'' | b'"' | b'`', Lexing::GoogleSql | Lexing::Databricks) => {
            Some(escaped_end(bytes, at, lexing))
        }
        (b'-', _) if bytes.get(at + 1) == Some(&b'-') => Some(line_end(bytes, at)),
        (b'#', Lexing::GoogleSql) => Some(line_end(bytes, at)),
        (b'/', _) if bytes.get(at + 1) == Some(&b'*') => {
            Some(comment_end(bytes, at, lexing != Lexing::GoogleSql))
        }
        (b'$', Lexing::Postgres) if at > 0 && is_word(bytes[at - 1]) => None,
        (b'$', Lexing::Postgres) if placeholder_digits(bytes, at) == 0 => {
            dollar_quoted_end(bytes, at)
        }
        _ => None,
    }
}

/// Just past the end of the string or backtick-quoted name starting at `start`, in a dialect where a backslash escapes the byte after it: a GoogleSQL `'''…'''` or `"""…"""` string runs to its tripled quote, and a Databricks `r'…'` raw string takes no escapes.
fn escaped_end(bytes: &[u8], start: usize, lexing: Lexing) -> usize {
    let quote = bytes[start];
    let tripled = lexing == Lexing::GoogleSql
        && quote != b'`'
        && bytes.get(start + 1) == Some(&quote)
        && bytes.get(start + 2) == Some(&quote);
    let raw = lexing == Lexing::Databricks
        && quote != b'`'
        && start > 0
        && matches!(bytes[start - 1], b'r' | b'R')
        && (start == 1 || !is_word(bytes[start - 2]));
    let mut at = start + if tripled { 3 } else { 1 };
    while at < bytes.len() {
        match bytes[at] {
            b'\\' if !raw && (quote != b'`' || lexing == Lexing::GoogleSql) => at += 2,
            byte if byte == quote && tripled => {
                if bytes.get(at + 1) == Some(&quote) && bytes.get(at + 2) == Some(&quote) {
                    return at + 3;
                }
                at += 1;
            }
            b'`' if quote == b'`'
                && lexing == Lexing::Databricks
                && bytes.get(at + 1) == Some(&b'`') =>
            {
                at += 2;
            }
            byte if byte == quote => return at + 1,
            _ => at += 1,
        }
    }
    bytes.len()
}

/// The digits of the `$n` placeholder at `at`; 0 when none starts there.
fn placeholder_digits(bytes: &[u8], at: usize) -> usize {
    if bytes[at] != b'$' || (at > 0 && is_word(bytes[at - 1])) {
        return 0;
    }
    bytes[at + 1..]
        .iter()
        .take_while(|byte| byte.is_ascii_digit())
        .count()
}

/// An error unless `sql` uses exactly `given` placeholders, numbered from `$1`.
pub(crate) fn check_count(sql: &str, given: usize, lexing: Lexing) -> Result<(), QueryError> {
    let expected = highest_placeholder(sql, lexing);
    if expected == given {
        Ok(())
    } else {
        Err(QueryError::ParamCount { expected, given })
    }
}

fn is_word(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

/// Just past the quote closing the one at `start`, a doubled quote standing for itself.
fn quoted_end(bytes: &[u8], start: usize, quote: u8) -> usize {
    let escapes = quote == b'\''
        && start > 0
        && matches!(bytes[start - 1], b'e' | b'E')
        && (start == 1 || !is_word(bytes[start - 2]));
    let mut at = start + 1;
    while at < bytes.len() {
        match bytes[at] {
            b'\\' if escapes => at += 2,
            byte if byte == quote && bytes.get(at + 1) == Some(&quote) => at += 2,
            byte if byte == quote => return at + 1,
            _ => at += 1,
        }
    }
    bytes.len()
}

fn line_end(bytes: &[u8], start: usize) -> usize {
    bytes[start..]
        .iter()
        .position(|byte| *byte == b'\n')
        .map_or(bytes.len(), |offset| start + offset + 1)
}

/// Just past the `*/` closing the comment at `start`, counting nested comments when `nests`.
fn comment_end(bytes: &[u8], start: usize, nests: bool) -> usize {
    let (mut depth, mut at) = (0usize, start);
    while at + 1 < bytes.len() {
        match (bytes[at], bytes[at + 1]) {
            (b'/', b'*') if nests || depth == 0 => (depth, at) = (depth + 1, at + 2),
            (b'*', b'/') if depth == 1 => return at + 2,
            (b'*', b'/') => (depth, at) = (depth - 1, at + 2),
            _ => at += 1,
        }
    }
    bytes.len()
}

/// Just past the end of a `$tag$ … $tag$` body starting at `start`, or `None` when no tag starts there.
fn dollar_quoted_end(bytes: &[u8], start: usize) -> Option<usize> {
    let tag_length = bytes[start + 1..].iter().position(|byte| *byte == b'$')?;
    let tag = &bytes[start..start + tag_length + 2];
    if !tag[1..tag.len() - 1].iter().all(|byte| is_word(*byte))
        || tag.get(1).is_some_and(u8::is_ascii_digit)
    {
        return None;
    }
    let body = start + tag.len();
    Some(
        bytes[body..]
            .windows(tag.len())
            .position(|window| window == tag)
            .map_or(bytes.len(), |offset| body + offset + tag.len()),
    )
}
