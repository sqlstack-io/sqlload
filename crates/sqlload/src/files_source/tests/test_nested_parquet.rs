use std::sync::Arc;

use arrow_schema::{DataType, Field};

use crate::files_source::tests::helpers::{
    block_on, list, nested_parquet_column, nested_parquet_records, refusal_holds,
    snowflake_refusals,
};
use crate::files_source::tests::test_types::{
    NestedParquetTestCase, ParquetRecordsTestCase, SnowflakeNestedTestCase,
};

#[test]
fn given_parquet_lists_structs_and_maps_when_reading_then_each_loads_as_json() -> Result<(), String>
{
    let test_cases = [
        NestedParquetTestCase {
            description: "a list is a JSON array: a NULL element is null, an empty list [], a NULL list NULL",
            column: "tags",
            expected_type: "json",
            expected_values: "[\"a\",null,\"say \\\"hi\\\"\"]|[]|NULL",
        },
        NestedParquetTestCase {
            description: "a struct is an object with its fields in order",
            column: "point",
            expected_type: "json",
            expected_values: "{\"x\":1.5,\"y\":1}|{\"x\":-2.25,\"y\":2}|{\"x\":null,\"y\":3}",
        },
        NestedParquetTestCase {
            description: "a map is an object keyed by its keys",
            column: "attrs",
            expected_type: "json",
            expected_values: "{\"k\":1}|{}|{\"a\":null}",
        },
        NestedParquetTestCase {
            description: "lists nest",
            column: "grid",
            expected_type: "json",
            expected_values: "[[1,2],[3]]|[]|[null]",
        },
        NestedParquetTestCase {
            description: "a field of Arrow's NULL type is null, not empty text",
            column: "opt",
            expected_type: "json",
            expected_values: "{\"a\":null,\"b\":1}|{\"a\":null,\"b\":2}|{\"a\":null,\"b\":3}",
        },
        NestedParquetTestCase {
            description: "dictionary-encoded values inside a list keep their type",
            column: "codes",
            expected_type: "json",
            expected_values: "[5,7]|[5]|[]",
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            block_on(nested_parquet_column(test_case.column))?,
            (
                test_case.expected_type.to_owned(),
                test_case.expected_values.to_owned()
            ),
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_parquet_rows_loaded_whole_when_reading_then_each_row_is_one_object_and_snowflake_refuses_values_it_writes_otherwise()
-> Result<(), String> {
    let test_cases = [ParquetRecordsTestCase {
        description: "each row is an object of its columns in the file's order, nested values as nested columns load, a NULL as null; Snowflake refuses the first column it writes otherwise, named",
        expected_rows: concat!(
            r#"{"opt":{"a":null,"b":1},"codes":[5,7],"tags":["a",null,"say \"hi\""],"point":{"x":1.5,"y":1},"attrs":{"k":1},"grid":[[1,2],[3]]}"#,
            "|",
            r#"{"opt":{"a":null,"b":2},"codes":[5],"tags":[],"point":{"x":-2.25,"y":2},"attrs":{},"grid":[]}"#,
            "|",
            r#"{"opt":{"a":null,"b":3},"codes":[],"tags":null,"point":{"x":null,"y":3},"attrs":{"a":null},"grid":[null]}"#,
        ),
        expected_snowflake_refusal: (
            "rows holding opt as Struct",
            "(a struct, whose NULL fields Snowflake leaves out)",
        ),
        expected_others_refused: true,
    }];
    for test_case in test_cases {
        let (refusal, others_refused, rows) = block_on(nested_parquet_records())?;
        let (starts, ends) = test_case.expected_snowflake_refusal;
        assert_eq!(rows, test_case.expected_rows, "{}", test_case.description);
        assert!(
            refusal
                .as_deref()
                .is_some_and(|reason| reason.starts_with(starts) && reason.ends_with(ends)),
            "{}: {refusal:?}",
            test_case.description
        );
        assert_eq!(
            others_refused, test_case.expected_others_refused,
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_parquet_floats_inside_lists_or_whole_rows_when_planning_a_snowflake_load_then_snowflake_reads_them_itself_and_other_differences_stay_refused()
-> Result<(), String> {
    let test_cases = [
        SnowflakeNestedTestCase {
            description: "a list of doubles, beside a double: Snowflake keeps each as the same double",
            columns: vec![
                ("scores", list(DataType::Float64)),
                ("ratio", DataType::Float64),
            ],
            expected_column_refusal: None,
            expected_record_refusal: None,
        },
        SnowflakeNestedTestCase {
            description: "a large list of doubles",
            columns: vec![(
                "scores",
                DataType::LargeList(Arc::new(Field::new("item", DataType::Float64, true))),
            )],
            expected_column_refusal: None,
            expected_record_refusal: None,
        },
        SnowflakeNestedTestCase {
            description: "32-bit floats inside a list stay refused, whole rows too: Snowflake widens 0.1 to 0.10000000149011612 where SQLLoad writes 0.1",
            columns: vec![("scores", list(DataType::Float32))],
            expected_column_refusal: Some("32-bit floats"),
            expected_record_refusal: Some("rows holding scores as List(Float32"),
        },
        SnowflakeNestedTestCase {
            description: "whole rows with a 32-bit float column stay refused, though the column alone loads",
            columns: vec![("ratio", DataType::Float32)],
            expected_column_refusal: None,
            expected_record_refusal: Some("rows holding ratio as Float32 (32-bit floats"),
        },
        SnowflakeNestedTestCase {
            description: "a list of lists of doubles, as a matrix",
            columns: vec![("matrix", list(list(DataType::Float64)))],
            expected_column_refusal: None,
            expected_record_refusal: None,
        },
        SnowflakeNestedTestCase {
            description: "half-precision floats stay refused, whole rows too",
            columns: vec![("scores", list(DataType::Float16))],
            expected_column_refusal: Some("half-precision floats"),
            expected_record_refusal: Some("rows holding scores as List(Float16"),
        },
        SnowflakeNestedTestCase {
            description: "decimals inside a list stay refused, written as numbers where SQLLoad writes text",
            columns: vec![("prices", list(DataType::Decimal128(10, 2)))],
            expected_column_refusal: Some("decimals"),
            expected_record_refusal: Some("decimals"),
        },
        SnowflakeNestedTestCase {
            description: "a struct of doubles stays refused for its NULL fields, not its floats",
            columns: vec![(
                "point",
                DataType::Struct(vec![Field::new("x", DataType::Float64, true)].into()),
            )],
            expected_column_refusal: Some("a struct, whose NULL fields Snowflake leaves out"),
            expected_record_refusal: Some("a struct"),
        },
        SnowflakeNestedTestCase {
            description: "whole rows with a float column load, but a timestamp column still refuses them",
            columns: vec![
                ("ratio", DataType::Float64),
                (
                    "at",
                    DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
                ),
            ],
            expected_column_refusal: None,
            expected_record_refusal: Some("rows holding at as Timestamp"),
        },
    ];
    for test_case in test_cases {
        let (column, record) = snowflake_refusals(&test_case.columns)?;
        assert!(
            refusal_holds(column.as_deref(), test_case.expected_column_refusal),
            "{}: {column:?}",
            test_case.description
        );
        assert!(
            refusal_holds(record.as_deref(), test_case.expected_record_refusal),
            "{}: {record:?}",
            test_case.description
        );
    }
    Ok(())
}
