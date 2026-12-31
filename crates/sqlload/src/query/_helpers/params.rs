//! The `$1`, `$2` placeholders a statement uses.

use crate::query::errors::QueryError;

/// The highest `$n` placeholder `sql` uses outside its strings, quoted names, comments and dollar-quoted bodies; 0 for none.
pub(crate) fn highest_placeholder(sql: &str) -> usize {
    let bytes = sql.as_bytes();
    let mut highest = 0;
    let mut at = 0;
    while at < bytes.len() {
        at = match bytes[at] {
            b'\'' => quoted_end(bytes, at, b'\''),
            b'"' => quoted_end(bytes, at, b'"'),
            b'-' if bytes.get(at + 1) == Some(&b'-') => line_end(bytes, at),
            b'/' if bytes.get(at + 1) == Some(&b'*') => comment_end(bytes, at),
            b'$' => {
                let digits = bytes[at + 1..]
                    .iter()
                    .take_while(|byte| byte.is_ascii_digit())
                    .count();
                let follows_word = at > 0 && is_word(bytes[at - 1]);
                if digits > 0 && !follows_word {
                    let number = &sql[at + 1..at + 1 + digits];
                    highest = highest.max(number.parse().unwrap_or(usize::MAX));
                    at + 1 + digits
                } else {
                    dollar_quoted_end(bytes, at).unwrap_or(at + 1)
                }
            }
            _ => at + 1,
        };
    }
    highest
}

/// An error unless `sql` uses exactly `given` placeholders, numbered from `$1`.
pub(crate) fn check_count(sql: &str, given: usize) -> Result<(), QueryError> {
    let expected = highest_placeholder(sql);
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
    let escapes = quote == b'\'' && start > 0 && matches!(bytes[start - 1], b'e' | b'E');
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

/// Just past the `*/` closing the comment at `start`; comments nest, as in Postgres and DuckDB.
fn comment_end(bytes: &[u8], start: usize) -> usize {
    let (mut depth, mut at) = (0usize, start);
    while at + 1 < bytes.len() {
        match (bytes[at], bytes[at + 1]) {
            (b'/', b'*') => (depth, at) = (depth + 1, at + 2),
            (b'*', b'/') if depth == 1 => return at + 2,
            (b'*', b'/') => (depth, at) = (depth - 1, at + 2),
            _ => at += 1,
        }
    }
    bytes.len()
}

/// Just past the end of a `$tag$ … $tag$` body starting at `start`, or `None` when no tag starts there.
fn dollar_quoted_end(bytes: &[u8], start: usize) -> Option<usize> {
    let tag_length = bytes[start + 1..]
        .iter()
        .position(|byte| *byte == b'$')?;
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
