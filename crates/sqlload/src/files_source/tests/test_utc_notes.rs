use crate::column_types::models::ColumnType;
use crate::files_source::models::{
    FileColumn, FilesEncoding, FilesTable, SourceFormat, StoredRead,
};
use crate::files_source::tests::test_types::UtcNotesTestCase;

#[test]
fn given_a_utc_marked_parquet_timestamp_when_a_pin_reads_it_then_only_a_timestamp_ntz_pin_notes_the_dropped_marker()
 {
    let test_cases = [
        UtcNotesTestCase {
            description: "a Parquet timestamp_tz pinned as timestamp_ntz drops its UTC marker and keeps its time",
            format: SourceFormat::Parquet,
            columns: vec![
                ("updated_at", ColumnType::TimestampTz),
                ("created_at", ColumnType::TimestampTz),
            ],
            pinned: vec![("updated_at", ColumnType::TimestampNtz)],
            expected_notes: vec!["updated_at: UTC marker dropped, time kept"],
        },
        UtcNotesTestCase {
            description: "a timestamp_ntz in the files pinned as timestamp_tz has no marker to drop",
            format: SourceFormat::Parquet,
            columns: vec![("updated_at", ColumnType::TimestampNtz)],
            pinned: vec![("updated_at", ColumnType::TimestampTz)],
            expected_notes: Vec::new(),
        },
        UtcNotesTestCase {
            description: "a JSON timestamp with an offset pinned as timestamp_ntz is converted, not a marker dropped",
            format: SourceFormat::Ndjson,
            columns: vec![("updated_at", ColumnType::TimestampTz)],
            pinned: vec![("updated_at", ColumnType::TimestampNtz)],
            expected_notes: Vec::new(),
        },
    ];
    for test_case in &test_cases {
        let table = FilesTable {
            files: Vec::new(),
            columns: test_case
                .columns
                .iter()
                .map(|(name, column_type)| FileColumn {
                    name: (*name).to_owned(),
                    column_type: Ok(column_type.clone()),
                    direct_refusal: None,
                    snowflake_refusal: None,
                    stored_read: StoredRead::Plain,
                    lists: None,
                    repeat_of: None,
                    only_nulls: false,
                })
                .collect(),
            problems: Vec::new(),
            skipped: 0,
            unmatched: 0,
            dropped: Vec::new(),
            replaced: Vec::new(),
            objects: Vec::new(),
        };
        let encoding = FilesEncoding {
            format: test_case.format,
            pinned: test_case
                .pinned
                .iter()
                .map(|(name, column_type)| ((*name).to_owned(), column_type.clone()))
                .collect(),
            ..FilesEncoding::default()
        };
        assert_eq!(
            table.utc_notes(&encoding),
            test_case.expected_notes,
            "{}",
            test_case.description
        );
    }
}
