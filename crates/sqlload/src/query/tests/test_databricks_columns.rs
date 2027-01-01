//! Each Databricks column's Arrow field, planned from its SQL type text, and each parameter as the Statement Execution API takes it.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, IntervalUnit, TimeUnit};
use serde_json::json;

use crate::query::_helpers::databricks::columns::field;
use crate::query::_helpers::databricks::params::bound;
use crate::query::constants::{AS_TEXT_KEY, EXTENSION_NAME_KEY, SOURCE_TYPE_KEY};
use crate::query::errors::QueryError;
use crate::query::models::Param;
use crate::query::tests::test_types::{DatabricksFieldTestCase, DatabricksParamTestCase};

#[test]
fn given_a_databricks_type_text_when_planning_its_column_then_it_gets_its_exact_arrow_type_or_is_read_as_text()
 {
    let element = |data_type: DataType| Arc::new(Field::new("element", data_type, true));
    let test_cases = [
        DatabricksFieldTestCase {
            description: "a lower-case decimal keeps its sizes",
            type_text: "decimal(18,2)",
            expected_type: DataType::Decimal128(18, 2),
            expected_metadata: vec![],
        },
        DatabricksFieldTestCase {
            description: "a decimal without sizes is Databricks' DECIMAL(10,0)",
            type_text: "DECIMAL",
            expected_type: DataType::Decimal128(10, 0),
            expected_metadata: vec![],
        },
        DatabricksFieldTestCase {
            description: "a TIMESTAMP is in the session's zone, a TIMESTAMP_NTZ in none",
            type_text: "TIMESTAMP",
            expected_type: DataType::Timestamp(TimeUnit::Microsecond, Some("Europe/Paris".into())),
            expected_metadata: vec![],
        },
        DatabricksFieldTestCase {
            description: "a TIMESTAMP_NTZ has no zone",
            type_text: "TIMESTAMP_NTZ",
            expected_type: DataType::Timestamp(TimeUnit::Microsecond, None),
            expected_metadata: vec![],
        },
        DatabricksFieldTestCase {
            description: "a year-month interval is a year-month Arrow interval, named",
            type_text: "interval year to month",
            expected_type: DataType::Interval(IntervalUnit::YearMonth),
            expected_metadata: vec![(SOURCE_TYPE_KEY, "INTERVAL YEAR TO MONTH")],
        },
        DatabricksFieldTestCase {
            description: "an hour interval is a day-time one, a duration",
            type_text: "INTERVAL HOUR",
            expected_type: DataType::Duration(TimeUnit::Microsecond),
            expected_metadata: vec![(SOURCE_TYPE_KEY, "INTERVAL HOUR")],
        },
        DatabricksFieldTestCase {
            description: "a VARIANT is JSON text",
            type_text: "VARIANT",
            expected_type: DataType::Utf8,
            expected_metadata: vec![
                (EXTENSION_NAME_KEY, "arrow.json"),
                (SOURCE_TYPE_KEY, "VARIANT"),
            ],
        },
        DatabricksFieldTestCase {
            description: "a struct as DESCRIBE QUERY writes it, a map's comma and a decimal's inside its members",
            type_text: "struct<a:int,b:map<string,decimal(5,1)>>",
            expected_type: DataType::Struct(Fields::from(vec![
                Field::new("a", DataType::Int32, true),
                Field::new(
                    "b",
                    DataType::Map(
                        Arc::new(Field::new(
                            "entries",
                            DataType::Struct(Fields::from(vec![
                                Field::new("key", DataType::Utf8, false),
                                Field::new("value", DataType::Decimal128(5, 1), true),
                            ])),
                            false,
                        )),
                        false,
                    ),
                    true,
                ),
            ])),
            expected_metadata: vec![],
        },
        DatabricksFieldTestCase {
            description: "a quoted member name with a space and a doubled backtick, and a NOT NULL member",
            type_text: "STRUCT<`b ``c`: ARRAY<STRING>, d: INT NOT NULL>",
            expected_type: DataType::Struct(Fields::from(vec![
                Field::new("b `c", DataType::List(element(DataType::Utf8)), true),
                Field::new("d", DataType::Int32, true),
            ])),
            expected_metadata: vec![],
        },
        DatabricksFieldTestCase {
            description: "a decimal wider than 38 digits is read as text",
            type_text: "DECIMAL(39,0)",
            expected_type: DataType::Utf8,
            expected_metadata: vec![(AS_TEXT_KEY, "true"), (SOURCE_TYPE_KEY, "DECIMAL(39,0)")],
        },
        DatabricksFieldTestCase {
            description: "an array of geometries is read as text whole, named by its full type",
            type_text: "ARRAY<GEOMETRY(4326)>",
            expected_type: DataType::Utf8,
            expected_metadata: vec![
                (AS_TEXT_KEY, "true"),
                (SOURCE_TYPE_KEY, "ARRAY<GEOMETRY(4326)>"),
            ],
        },
        DatabricksFieldTestCase {
            description: "a member with a comment is read as text whole",
            type_text: "STRUCT<a: INT COMMENT 'x'>",
            expected_type: DataType::Utf8,
            expected_metadata: vec![
                (AS_TEXT_KEY, "true"),
                (SOURCE_TYPE_KEY, "STRUCT<a: INT COMMENT 'x'>"),
            ],
        },
    ];
    for test_case in &test_cases {
        let planned = field("c", test_case.type_text, "Europe/Paris");
        let mut metadata: Vec<(&str, &str)> = planned
            .metadata()
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
            .collect();
        metadata.sort_unstable();
        assert_eq!(
            (planned.data_type(), metadata),
            (
                &test_case.expected_type,
                test_case.expected_metadata.clone()
            ),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_parameters_when_binding_them_on_databricks_then_each_gets_a_named_marker_and_the_type_databricks_reads()
 {
    let test_cases = [
        DatabricksParamTestCase {
            description: "bytes go as hex through unhex, and a NULL as a STRING with no value",
            sql: "SELECT $1 AS b, $2 AS n, '$3' AS kept",
            params: vec![Param::Bytes(vec![0x01, 0xab]), Param::Null],
            expected_bound: Ok((
                "SELECT unhex(:p1) AS b, :p2 AS n, '$3' AS kept",
                json!([
                    { "name": "p1", "type": "STRING", "value": "01ab" },
                    { "name": "p2", "type": "STRING" },
                ]),
            )),
        },
        DatabricksParamTestCase {
            description: "a decimal keeps its written scale, or as much of it as fits in 38 digits, and an unsigned integer is DECIMAL(20,0)",
            sql: "SELECT $1, $2, $3",
            params: vec![
                Param::Decimal("-0.50".to_owned()),
                Param::UInt64(u64::MAX),
                Param::Decimal(format!("1.{}", "0".repeat(40))),
            ],
            expected_bound: Ok((
                "SELECT :p1, :p2, :p3",
                json!([
                    { "name": "p1", "type": "DECIMAL(2,2)", "value": "-0.50" },
                    { "name": "p2", "type": "DECIMAL(20,0)", "value": "18446744073709551615" },
                    { "name": "p3", "type": "DECIMAL(38,37)", "value": format!("1.{}", "0".repeat(40)) },
                ]),
            )),
        },
        DatabricksParamTestCase {
            description: "months alone are a year-month interval; days and time, signs mixed, one day-time interval",
            sql: "SELECT $1, $2",
            params: vec![
                Param::Interval {
                    months: -14,
                    days: 0,
                    microseconds: 0,
                },
                Param::Interval {
                    months: 0,
                    days: 1,
                    microseconds: -1_500_000,
                },
            ],
            expected_bound: Ok((
                "SELECT :p1, :p2",
                json!([
                    { "name": "p1", "type": "INTERVAL YEAR TO MONTH", "value": "-1-2" },
                    { "name": "p2", "type": "INTERVAL DAY TO SECOND", "value": "0 23:59:58.500000" },
                ]),
            )),
        },
        DatabricksParamTestCase {
            description: "an interval with months and time is refused",
            sql: "SELECT $1",
            params: vec![Param::Interval {
                months: 1,
                days: 0,
                microseconds: 1,
            }],
            expected_bound: Err(QueryError::Sql {
                message: "a Databricks interval holds months or days and time, not both; bind them as two parameters".to_owned(),
                code: None,
            }),
        },
    ];
    for test_case in &test_cases {
        let got = bound(test_case.sql, &test_case.params)
            .map(|(sql, entries)| (sql, serde_json::Value::from(entries)));
        assert_eq!(
            got,
            test_case
                .expected_bound
                .clone()
                .map(|(sql, entries)| (sql.to_owned(), entries)),
            "{}",
            test_case.description
        );
    }
}
