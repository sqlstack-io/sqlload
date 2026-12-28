use crate::column_types::models::ColumnType;
use crate::snowflake_source::tests::helpers::{convert_header, convert_values};
use crate::snowflake_source::tests::test_types::{ConvertBatchTestCase, ConvertHeaderTestCase};

#[test]
fn given_unloaded_values_when_converting_then_they_are_exact_and_a_value_that_does_not_fit_fails() {
    let test_cases = [
        ConvertBatchTestCase {
            description: "a zoned timestamp is exact to the microsecond, before the epoch too",
            unloaded: (18, 0),
            values: &[Some(1_794_112_872_123_456), Some(-1), None],
            output: ColumnType::TimestampTz,
            expected_values: Ok(vec![
                "2026-11-08T04:41:12.123456Z",
                "1969-12-31T23:59:59.999999Z",
                "",
            ]),
        },
        ConvertBatchTestCase {
            description: "a wall-clock timestamp has no zone",
            unloaded: (18, 0),
            values: &[Some(1_794_112_872_123_456)],
            output: ColumnType::TimestampNtz,
            expected_values: Ok(vec!["2026-11-08T04:41:12.123456"]),
        },
        ConvertBatchTestCase {
            description: "a time is microseconds since midnight",
            unloaded: (18, 0),
            values: &[Some(45_296_789_012)],
            output: ColumnType::Time,
            expected_values: Ok(vec!["12:34:56.789012"]),
        },
        ConvertBatchTestCase {
            description: "a 38-digit decimal keeps every digit",
            unloaded: (38, 10),
            values: &[Some(-12_345_678_901_234_567_890_123_456_789_012_345_678)],
            output: ColumnType::Decimal {
                precision: 38,
                scale: 10,
            },
            expected_values: Ok(vec!["-1234567890123456789012345678.9012345678"]),
        },
        ConvertBatchTestCase {
            description: "an integer wider than 64 bits fails rather than becoming NULL",
            unloaded: (38, 0),
            values: &[Some(100_000_000_000_000_000_000)],
            output: ColumnType::Int,
            expected_values: Err("value"),
        },
    ];
    for test_case in test_cases {
        let converted = convert_values(test_case.unloaded, test_case.values, &test_case.output)
            .map_err(|error| error.split(": ").next().unwrap_or_default().to_owned());
        assert_eq!(
            converted,
            test_case
                .expected_values
                .map(|values| values.into_iter().map(str::to_owned).collect())
                .map_err(str::to_owned),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_unloaded_files_when_their_header_is_not_the_unloads_then_converting_fails_naming_both() {
    let test_cases = [
        ConvertHeaderTestCase {
            description: "the unload's names in order convert",
            header: &["SQLLOAD_COLUMN_1", "SQLLOAD_COLUMN_2"],
            expected_outcome: Ok(()),
        },
        ConvertHeaderTestCase {
            description: "the names in another case still convert",
            header: &["sqlload_column_1", "SqlLoad_Column_2"],
            expected_outcome: Ok(()),
        },
        ConvertHeaderTestCase {
            description: "a header under the loaded names fails",
            header: &["order_id", "quantity"],
            expected_outcome: Err("the unloaded files' column 1 is order_id, not SQLLOAD_COLUMN_1"),
        },
        ConvertHeaderTestCase {
            description: "a file with a column fewer fails",
            header: &["SQLLOAD_COLUMN_1"],
            expected_outcome: Err("the unloaded files have 1 columns, not the unload's 2"),
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            convert_header(test_case.header),
            test_case.expected_outcome.map_err(str::to_owned),
            "{}",
            test_case.description
        );
    }
}
