use crate::column_types::models::ColumnType;
use crate::files_source::models::{
    FileColumn, FilesEncoding, FilesTable, SourceFormat, StoredRead,
};
use crate::files_source::tests::test_types::ConversionNotesTestCase;

#[test]
fn given_a_parquet_timestamp_when_a_pin_reads_it_then_plan_notes_each_conversion_made_in_place() {
    let test_cases = [
        ConversionNotesTestCase {
            description: "a Parquet timestamp_tz pinned as timestamp_ntz drops its UTC marker and keeps its time",
            format: SourceFormat::Parquet,
            columns: vec![
                ("updated_at", ColumnType::TimestampTz, false),
                ("created_at", ColumnType::TimestampTz, false),
            ],
            pinned: vec![("updated_at", ColumnType::TimestampNtz)],
            expected_notes: vec!["updated_at: UTC marker dropped, time kept"],
        },
        ConversionNotesTestCase {
            description: "a Parquet timestamp in another zone pinned as timestamp_ntz keeps its time in UTC too",
            format: SourceFormat::Parquet,
            columns: vec![("updated_at", ColumnType::TimestampTz, true)],
            pinned: vec![("updated_at", ColumnType::TimestampNtz)],
            expected_notes: vec!["updated_at: UTC marker dropped, time kept"],
        },
        ConversionNotesTestCase {
            description: "a timestamp without a zone or in UTC pinned as date loads as its date",
            format: SourceFormat::Parquet,
            columns: vec![
                ("order_date", ColumnType::TimestampNtz, false),
                ("shipped_on", ColumnType::TimestampTz, false),
            ],
            pinned: vec![
                ("order_date", ColumnType::Date),
                ("shipped_on", ColumnType::Date),
            ],
            expected_notes: vec![
                "order_date: timestamp loaded as date",
                "shipped_on: timestamp loaded as date",
            ],
        },
        ConversionNotesTestCase {
            description: "a timestamp a file holds in another zone, pinned as date, has no in-place date",
            format: SourceFormat::Parquet,
            columns: vec![("order_date", ColumnType::TimestampTz, true)],
            pinned: vec![("order_date", ColumnType::Date)],
            expected_notes: Vec::new(),
        },
        ConversionNotesTestCase {
            description: "a timestamp_ntz in the files pinned as timestamp_tz has no marker to drop",
            format: SourceFormat::Parquet,
            columns: vec![("updated_at", ColumnType::TimestampNtz, false)],
            pinned: vec![("updated_at", ColumnType::TimestampTz)],
            expected_notes: Vec::new(),
        },
        ConversionNotesTestCase {
            description: "a JSON timestamp pinned as timestamp_ntz or date is converted by SQLLoad, not in place",
            format: SourceFormat::Ndjson,
            columns: vec![
                ("updated_at", ColumnType::TimestampTz, false),
                ("order_date", ColumnType::TimestampNtz, false),
            ],
            pinned: vec![
                ("updated_at", ColumnType::TimestampNtz),
                ("order_date", ColumnType::Date),
            ],
            expected_notes: Vec::new(),
        },
    ];
    for test_case in &test_cases {
        let table = FilesTable {
            files: Vec::new(),
            columns: test_case
                .columns
                .iter()
                .map(|(name, column_type, local_zone)| FileColumn {
                    name: (*name).to_owned(),
                    column_type: Ok(column_type.clone()),
                    direct_refusal: None,
                    snowflake_refusal: None,
                    stored_read: StoredRead::Plain,
                    lists: None,
                    repeat_of: None,
                    local_zone: *local_zone,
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
            table.conversion_notes(&encoding),
            test_case.expected_notes,
            "{}",
            test_case.description
        );
    }
}
