//! The pieces of a `path_columns` pattern.

use crate::column_types::main::parse_type::parse_type;
use crate::column_types::models::{ColumnType, Warehouse};
use crate::files_source::constants::DEFAULT_CAPTURE_TYPE;

/// One capture's column, type and the `format` it is written in, if any.
type Capture = (String, ColumnType, Option<String>);

/// The regex for one folder or file name of a template, and its captures in order, each with the `format` it is written in, if any.
pub(crate) fn segment_pattern(
    segment: &str,
    destinations: &[Warehouse],
) -> Result<(String, Vec<Capture>), String> {
    let mut pattern = String::new();
    let mut captures: Vec<Capture> = Vec::new();
    let mut rest = segment;
    while let Some(next) = rest.chars().next() {
        match next {
            '*' => {
                pattern.push_str("[^/]*");
                rest = &rest[1..];
            }
            '{' => {
                let Some((inside, after)) = rest[1..].split_once('}') else {
                    return Err(format!("{{ in {segment:?} is never closed"));
                };
                let (name, column_type, format) = capture(inside, destinations)?;
                match &format {
                    Some(format) => pattern.push_str(&format_pattern(&name, &column_type, format)?),
                    None => pattern.push_str(value_pattern(&column_type)),
                }
                captures.push((name, column_type, format));
                rest = after;
            }
            '}' => return Err(format!("}} in {segment:?} closes nothing")),
            _ => {
                let end = rest.find(['*', '{', '}']).unwrap_or(rest.len());
                pattern.push_str(&regex::escape(&rest[..end]));
                rest = &rest[end..];
            }
        }
    }
    Ok((pattern, captures))
}

/// The column, type and format of one `{name}`, `{name:type}` or `{name:type:format}`; a format is for `date` and `timestamp_ntz` only.
fn capture(inside: &str, destinations: &[Warehouse]) -> Result<Capture, String> {
    let (name, written) = inside
        .split_once(':')
        .unwrap_or((inside, DEFAULT_CAPTURE_TYPE));
    let (written, format) = match written.split_once(':') {
        Some((written, format)) => (written, Some(format.to_owned())),
        None => (written, None),
    };
    let name = name.trim();
    let valid = !name.is_empty()
        && name
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || character == '_');
    if !valid {
        return Err(format!(
            "{{{inside}}} must name a column with letters, digits and _"
        ));
    }
    let parsed = parse_type(written, destinations).map_err(|error| format!("{name}: {error}"))?;
    if let Some(format) = &format {
        format_problem(&parsed.column_type).map_or(Ok(()), |problem| {
            Err(format!("{name}: format {format:?} {problem}"))
        })?;
    }
    Ok((name.to_owned(), parsed.column_type, format))
}

/// Why `format` can't write a value of `column_type`: only a date or a timestamp without a zone has one.
fn format_problem(column_type: &ColumnType) -> Option<String> {
    match column_type {
        ColumnType::Date | ColumnType::TimestampNtz => None,
        other => Some(format!(
            "is for date and timestamp_ntz captures, not {other}"
        )),
    }
}

/// What a capture written in `format` matches: %Y four digits, %y, %m, %d, %H, %M and %S two, %% a percent sign, and anything else itself. A date's format names its year, month and day, and a timestamp's also its hour and minute.
fn format_pattern(name: &str, column_type: &ColumnType, format: &str) -> Result<String, String> {
    let mut pattern = String::from("(");
    let mut directives: Vec<char> = Vec::new();
    let mut characters = format.chars();
    while let Some(character) = characters.next() {
        if character != '%' {
            pattern.push_str(&regex::escape(&character.to_string()));
            continue;
        }
        match characters.next() {
            Some('Y') => {
                directives.push('Y');
                pattern.push_str("[0-9]{4}");
            }
            Some(directive @ ('y' | 'm' | 'd' | 'H' | 'M' | 'S')) => {
                directives.push(directive);
                pattern.push_str("[0-9]{2}");
            }
            Some('%') => pattern.push('%'),
            other => {
                return Err(format!(
                    "{name}: format {format:?} has %{}, but only %Y, %y, %m, %d, %H, %M, %S and %% are allowed",
                    other.map(String::from).unwrap_or_default()
                ));
            }
        }
    }
    let has = |directive: char| directives.contains(&directive);
    let date = (has('Y') || has('y')) && has('m') && has('d');
    if !date {
        return Err(format!(
            "{name}: format {format:?} must have %Y or %y, %m and %d"
        ));
    }
    if *column_type == ColumnType::TimestampNtz && !(has('H') && has('M')) {
        return Err(format!(
            "{name}: format {format:?} must have %H and %M for a timestamp_ntz"
        ));
    }
    pattern.push(')');
    Ok(pattern)
}

/// What a capture of `column_type` matches inside one segment: a date as `YYYY-MM-DD` or `YYYYMMDD`, an integer as ASCII digits (no sign), anything else as the shortest run of characters the rest of the template allows.
fn value_pattern(column_type: &ColumnType) -> &'static str {
    match column_type {
        ColumnType::Date => "([0-9]{4}-[0-9]{2}-[0-9]{2}|[0-9]{8})",
        ColumnType::Int | ColumnType::SmallInt => "([0-9]+)",
        _ => "([^/]+?)",
    }
}
