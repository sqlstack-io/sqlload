//! Each BigQuery column's Arrow field, planned from its dry-run schema field, and interval texts read exactly.

use arrow_array::types::IntervalMonthDayNano;
use arrow_schema::{DataType, Field, Fields, IntervalUnit, TimeUnit};
use serde_json::json;

use crate::query::_helpers::bigquery::columns::{field, interval};
use crate::query::constants::{AS_TEXT_KEY, EXTENSION_NAME_KEY, SOURCE_TYPE_KEY};
use crate::query::tests::test_types::{BigQueryFieldTestCase, IntervalTextTestCase};

#[test]
fn given_a_dry_run_field_when_planning_its_column_then_it_gets_the_arrow_type_the_storage_read_api_sends_and_the_modules_metadata()
 {
    let utc = || DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let test_cases = [
        BigQueryFieldTestCase {
            description: "NUMERIC without sizes is decimal128(38, 9)",
            described: json!({ "name": "n", "type": "NUMERIC" }),
            expected_type: DataType::Decimal128(38, 9),
            expected_metadata: vec![],
        },
        BigQueryFieldTestCase {
            description: "NUMERIC(10, 2) keeps its sizes",
            described: json!({ "name": "n", "type": "NUMERIC", "precision": "10", "scale": "2" }),
            expected_type: DataType::Decimal128(10, 2),
            expected_metadata: vec![],
        },
        BigQueryFieldTestCase {
            description: "NUMERIC(12) has scale 0",
            described: json!({ "name": "n", "type": "NUMERIC", "precision": "12" }),
            expected_type: DataType::Decimal128(12, 0),
            expected_metadata: vec![],
        },
        BigQueryFieldTestCase {
            description: "BIGNUMERIC is decimal256(76, 38), named as its source type",
            described: json!({ "name": "b", "type": "BIGNUMERIC" }),
            expected_type: DataType::Decimal256(76, 38),
            expected_metadata: vec![(SOURCE_TYPE_KEY, "BIGNUMERIC")],
        },
        BigQueryFieldTestCase {
            description: "DATETIME is microseconds without a zone",
            described: json!({ "name": "t", "type": "DATETIME" }),
            expected_type: DataType::Timestamp(TimeUnit::Microsecond, None),
            expected_metadata: vec![],
        },
        BigQueryFieldTestCase {
            description: "TIMESTAMP is microseconds in UTC",
            described: json!({ "name": "t", "type": "TIMESTAMP" }),
            expected_type: utc(),
            expected_metadata: vec![],
        },
        BigQueryFieldTestCase {
            description: "JSON is text marked arrow.json",
            described: json!({ "name": "j", "type": "JSON" }),
            expected_type: DataType::Utf8,
            expected_metadata: vec![
                (EXTENSION_NAME_KEY, "arrow.json"),
                (SOURCE_TYPE_KEY, "JSON"),
            ],
        },
        BigQueryFieldTestCase {
            description: "GEOGRAPHY is its WKT text",
            described: json!({ "name": "g", "type": "GEOGRAPHY" }),
            expected_type: DataType::Utf8,
            expected_metadata: vec![(AS_TEXT_KEY, "true"), (SOURCE_TYPE_KEY, "GEOGRAPHY")],
        },
        BigQueryFieldTestCase {
            description: "INTERVAL is a month-day-nano interval",
            described: json!({ "name": "i", "type": "INTERVAL" }),
            expected_type: DataType::Interval(IntervalUnit::MonthDayNano),
            expected_metadata: vec![(SOURCE_TYPE_KEY, "INTERVAL")],
        },
        BigQueryFieldTestCase {
            description: "RANGE<TIMESTAMP> is a struct of its two bounds",
            described: json!({ "name": "r", "type": "RANGE", "rangeElementType": { "type": "TIMESTAMP" } }),
            expected_type: DataType::Struct(Fields::from(vec![
                Field::new("start", utc(), true),
                Field::new("end", utc(), true),
            ])),
            expected_metadata: vec![(SOURCE_TYPE_KEY, "RANGE<TIMESTAMP>")],
        },
        BigQueryFieldTestCase {
            description: "a repeated record is a list of structs, its children planned the same way",
            described: json!({ "name": "lines", "type": "RECORD", "mode": "REPEATED", "fields": [
                { "name": "qty", "type": "INTEGER" },
                { "name": "wait", "type": "INTERVAL" },
            ] }),
            expected_type: DataType::List(std::sync::Arc::new(Field::new(
                "item",
                DataType::Struct(Fields::from(vec![
                    Field::new("qty", DataType::Int64, true),
                    Field::new("wait", DataType::Interval(IntervalUnit::MonthDayNano), true)
                        .with_metadata(std::collections::HashMap::from([(
                            SOURCE_TYPE_KEY.to_owned(),
                            "INTERVAL".to_owned(),
                        )])),
                ])),
                true,
            ))),
            expected_metadata: vec![],
        },
        BigQueryFieldTestCase {
            description: "a type the module doesn't know is text, named as its source type",
            described: json!({ "name": "x", "type": "GRAPH_PATH" }),
            expected_type: DataType::Utf8,
            expected_metadata: vec![(AS_TEXT_KEY, "true"), (SOURCE_TYPE_KEY, "GRAPH_PATH")],
        },
    ];
    for test_case in test_cases {
        let planned = field(&test_case.described).expect("a valid dry-run field");
        assert_eq!(
            planned.data_type(),
            &test_case.expected_type,
            "{}",
            test_case.description
        );
        let mut metadata: Vec<(&str, &str)> = planned
            .metadata()
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
            .collect();
        metadata.sort_unstable();
        assert_eq!(
            metadata, test_case.expected_metadata,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_an_interval_in_bigquerys_canonical_text_when_reading_it_then_each_part_keeps_its_own_sign_and_every_digit()
 {
    let test_cases = [
        IntervalTextTestCase {
            description: "years, months, days and a time with a fraction",
            text: "1-2 3 4:05:06.789",
            expected_interval: Ok(IntervalMonthDayNano::new(14, 3, 14_706_789_000_000)),
        },
        IntervalTextTestCase {
            description: "a negative year-month part and a negative time, days positive",
            text: "-1-2 3 -1:2:3.000005",
            expected_interval: Ok(IntervalMonthDayNano::new(-14, 3, -3_723_000_005_000)),
        },
        IntervalTextTestCase {
            description: "nine fraction digits are nanoseconds",
            text: "0-0 -1 0:0:0.123456789",
            expected_interval: Ok(IntervalMonthDayNano::new(0, -1, 123_456_789)),
        },
        IntervalTextTestCase {
            description: "ten fraction digits are refused rather than rounded",
            text: "0-0 0 0:0:0.1234567891",
            expected_interval: Err(
                "\"0-0 0 0:0:0.1234567891\" is not an INTERVAL in BigQuery's canonical form"
                    .to_owned(),
            ),
        },
        IntervalTextTestCase {
            description: "a text with a part missing is refused",
            text: "1-2 3",
            expected_interval: Err(
                "\"1-2 3\" is not an INTERVAL in BigQuery's canonical form".to_owned()
            ),
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            interval(test_case.text),
            test_case.expected_interval,
            "{}",
            test_case.description
        );
    }
}
