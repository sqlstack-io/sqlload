//! A cursor range flag as a date cursor reads it.

use crate::column_types::models::ColumnType;
use crate::cursor_bounds::main::utc_midnight_date::utc_midnight_date;

/// A cursor range flag as a cursor of `cursor_type` reads it: on a date cursor, a timestamp at midnight UTC becomes its date; anything else stays as given.
pub fn date_flag(cursor_type: Option<&ColumnType>, value: &Option<String>) -> Option<String> {
    match (cursor_type, value.as_deref().and_then(utc_midnight_date)) {
        (Some(ColumnType::Date), Some(date)) => Some(date),
        _ => value.clone(),
    }
}
