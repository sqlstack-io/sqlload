use crate::adapters::contract::models::CursorRange;
use crate::adapters::duckdb::tests::helpers::file_rows_in_range;
use crate::adapters::duckdb::tests::test_types::FileRowsTestCase;
use crate::column_types::models::ColumnType;

#[test]
fn given_a_cursor_range_when_counting_each_files_rows_then_the_query_reads_only_rows_in_the_range()
-> Result<(), String> {
    let test_cases = [
        FileRowsTestCase {
            description: "without a range, every file",
            cursor: None,
            bounds: (None, None),
            expected_lines: &["d1.csv|1", "d2.csv|1", "d3.csv|2", "d4.csv|1"],
        },
        FileRowsTestCase {
            description: "a date range holds its start and leaves out its end",
            cursor: Some(("day", ColumnType::Date)),
            bounds: (Some("2026-11-02"), Some("2026-11-04")),
            expected_lines: &["d2.csv|1", "d3.csv|2"],
        },
        FileRowsTestCase {
            description: "a range with only a start leaves out the days before it",
            cursor: Some(("day", ColumnType::Date)),
            bounds: (Some("2026-11-03"), None),
            expected_lines: &["d3.csv|2", "d4.csv|1"],
        },
        FileRowsTestCase {
            description: "an int cursor compares as numbers",
            cursor: Some(("seq", ColumnType::Int)),
            bounds: (Some("2"), Some("3")),
            expected_lines: &["d2.csv|1"],
        },
        FileRowsTestCase {
            description: "a text cursor compares as text",
            cursor: Some(("code", ColumnType::Text)),
            bounds: (Some("b"), Some("d")),
            expected_lines: &["d2.csv|1", "d3.csv|2"],
        },
    ];
    for test_case in test_cases {
        let range = test_case
            .cursor
            .as_ref()
            .map(|(column, column_type)| CursorRange {
                column,
                column_type,
                from: test_case.bounds.0,
                to: test_case.bounds.1,
            });
        assert_eq!(
            file_rows_in_range(range)?,
            test_case.expected_lines,
            "{}",
            test_case.description
        );
    }
    Ok(())
}
