use std::sync::Arc;

use arrow_array::{RecordBatch, StringArray};

use crate::adapters::contract::types::SqlAdapter;
use crate::adapters::snowflake::_helpers::dialect::values::non_json_text;
use crate::adapters::snowflake::models::SnowflakeSql;
use crate::adapters::snowflake::tests::test_types::{
    NativeJsonStagingTestCase, NonJsonTextTestCase,
};
use crate::column_types::models::ColumnType;
use crate::schema_plan::models::{ColumnOrigin, DesiredColumn};

#[test]
fn given_a_native_array_or_object_column_when_staging_rows_then_its_json_text_is_parsed_into_it() {
    let test_cases = [
        NativeJsonStagingTestCase {
            description: "a native ARRAY holds each list's elements, read from the staged JSON text",
            column_type: ColumnType::Native("ARRAY".to_owned()),
            expected_staging: ("VARCHAR", "CAST(PARSE_JSON(\"SCORES\") AS ARRAY)"),
        },
        NativeJsonStagingTestCase {
            description: "a native OBJECT, in any case, holds each record's keys",
            column_type: ColumnType::Native("object".to_owned()),
            expected_staging: ("VARCHAR", "CAST(PARSE_JSON(\"SCORES\") AS object)"),
        },
        NativeJsonStagingTestCase {
            description: "a structured ARRAY casts to its own element type",
            column_type: ColumnType::Native("ARRAY(FLOAT)".to_owned()),
            expected_staging: ("VARCHAR", "CAST(PARSE_JSON(\"SCORES\") AS ARRAY(FLOAT))"),
        },
        NativeJsonStagingTestCase {
            description: "a native VARIANT keeps its staged value as it is, text included",
            column_type: ColumnType::Native("VARIANT".to_owned()),
            expected_staging: ("VARIANT", "\"SCORES\""),
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            (
                SnowflakeSql.render_staging_type(&test_case.column_type),
                SnowflakeSql.render_source_expression_cast("scores", &test_case.column_type),
            ),
            (
                test_case.expected_staging.0.to_owned(),
                test_case.expected_staging.1.to_owned()
            ),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_text_that_is_not_json_in_a_native_array_or_object_column_when_writing_then_the_load_fails_naming_it()
 {
    let test_cases = [
        NonJsonTextTestCase {
            description: "JSON lists and NULLs write",
            column_type: ColumnType::Native("ARRAY".to_owned()),
            texts: vec![Some("[0.25,1.0]"), None, Some("[]"), Some("[null,null]")],
            expected_problem: None,
        },
        NonJsonTextTestCase {
            description: "the first text that isn't JSON fails the load, naming the column, row, value and the pins that load it",
            column_type: ColumnType::Native("ARRAY".to_owned()),
            texts: vec![Some("[1]"), None, Some("abc"), Some("{")],
            expected_problem: Some(
                "column scores: row 3 of a batch holds \"abc\", which isn't JSON (expected value at line 1 column 1), and a native(\"ARRAY\") column reads each value as a JSON array; pin scores as json, or as the type its values have",
            ),
        },
        NonJsonTextTestCase {
            description: "an OBJECT column refuses the same way",
            column_type: ColumnType::Native("OBJECT".to_owned()),
            texts: vec![Some("not json")],
            expected_problem: Some(
                "column scores: row 1 of a batch holds \"not json\", which isn't JSON (expected ident at line 1 column 2), and a native(\"OBJECT\") column reads each value as a JSON object; pin scores as json, or as the type its values have",
            ),
        },
        NonJsonTextTestCase {
            description: "JSON null and records write into an OBJECT, structured or not",
            column_type: ColumnType::Native("OBJECT(a INT)".to_owned()),
            texts: vec![Some("null"), Some("{\"a\":1}"), Some("{}")],
            expected_problem: None,
        },
        NonJsonTextTestCase {
            description: "a JSON value that isn't a list fails an ARRAY column, which Snowflake would wrap as one element",
            column_type: ColumnType::Native("array(float)".to_owned()),
            texts: vec![Some("[1.5]"), Some("1.5")],
            expected_problem: Some(
                "column scores: row 2 of a batch holds \"1.5\", which is JSON but not an array, and a native(\"array(float)\") column reads each value as a JSON array; pin scores as json, or as the type its values have",
            ),
        },
        NonJsonTextTestCase {
            description: "a list fails an OBJECT column",
            column_type: ColumnType::Native("OBJECT".to_owned()),
            texts: vec![Some("[1]")],
            expected_problem: Some(
                "column scores: row 1 of a batch holds \"[1]\", which is JSON but not an object, and a native(\"OBJECT\") column reads each value as a JSON object; pin scores as json, or as the type its values have",
            ),
        },
        NonJsonTextTestCase {
            description: "NaN and infinities outside strings write, as Snowflake's JSON holds them as doubles",
            column_type: ColumnType::Native("ARRAY".to_owned()),
            texts: vec![
                Some("[NaN,Infinity,-Infinity,\"NaN\"]"),
                Some("[[1.5,NaN]]"),
            ],
            expected_problem: None,
        },
        NonJsonTextTestCase {
            description: "a bare NaN is a number, not a list, so it fails an ARRAY column",
            column_type: ColumnType::Native("ARRAY".to_owned()),
            texts: vec![Some("NaN")],
            expected_problem: Some(
                "column scores: row 1 of a batch holds \"NaN\", which is JSON but not an array, and a native(\"ARRAY\") column reads each value as a JSON array; pin scores as json, or as the type its values have",
            ),
        },
        NonJsonTextTestCase {
            description: "a token where no value starts stays, so the text is still no JSON",
            column_type: ColumnType::Native("ARRAY".to_owned()),
            texts: vec![Some("[1NaN]")],
            expected_problem: Some(
                "column scores: row 1 of a batch holds \"[1NaN]\", which isn't JSON (expected `,` or `]` at line 1 column 3), and a native(\"ARRAY\") column reads each value as a JSON array; pin scores as json, or as the type its values have",
            ),
        },
        NonJsonTextTestCase {
            description: "escaped quotes and backslashes inside strings don't hide a token after them",
            column_type: ColumnType::Native("OBJECT".to_owned()),
            texts: vec![Some(r#"{"a\"NaN":NaN}"#), Some(r#"{"x\\":-Infinity}"#)],
            expected_problem: None,
        },
        NonJsonTextTestCase {
            description: "a native VARIANT takes plain text",
            column_type: ColumnType::Native("VARIANT".to_owned()),
            texts: vec![Some("abc")],
            expected_problem: None,
        },
    ];
    for test_case in test_cases {
        let batch = RecordBatch::try_from_iter([(
            "scores",
            Arc::new(StringArray::from(test_case.texts)) as arrow_array::ArrayRef,
        )])
        .expect("batch");
        let columns = [DesiredColumn {
            name: "scores".to_owned(),
            column_type: test_case.column_type,
            origin: ColumnOrigin::Source,
        }];
        assert_eq!(
            non_json_text(&batch, &columns).as_deref(),
            test_case.expected_problem,
            "{}",
            test_case.description
        );
    }
}
