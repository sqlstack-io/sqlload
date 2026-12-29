//! Where a direct `COPY` Snowflake stopped at a value stopped, from its error.

use crate::adapters::snowflake::constants::METADATA_PLACEHOLDER;
use crate::adapters::snowflake::models::FailedRow;

/// The file, line and row a `COPY` error names (`File 'orders/1.csv', line 4, character 1` and `Row 3, column ...`) when it shows a metadata column's placeholder in place of the value that failed, which it does whenever the `COPY` reads one; `None` for any other error.
pub(in crate::adapters) fn failed_row(message: &str) -> Option<FailedRow> {
    if !message.contains(METADATA_PLACEHOLDER) {
        return None;
    }
    let after_file = &message[message.find("File '")? + "File '".len()..];
    let file_end = after_file.find("', line ")?;
    let after_line = &after_file[file_end + "', line ".len()..];
    let after_row = &after_line[after_line.find("Row ")? + "Row ".len()..];
    Some(FailedRow {
        file: after_file[..file_end].to_owned(),
        line: leading_number(after_line)?,
        row: leading_number(after_row)?,
    })
}

/// The number `text` starts with; `None` without one, or past `u64`.
fn leading_number(text: &str) -> Option<u64> {
    let mut number: Option<u64> = None;
    for digit in text.bytes().take_while(u8::is_ascii_digit) {
        number = Some(
            number
                .unwrap_or(0)
                .checked_mul(10)?
                .checked_add(u64::from(digit - b'0'))?,
        );
    }
    number
}
