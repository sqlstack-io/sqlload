use crate::adapters::contract::main::newest_by_problem::newest_by_problem;
use crate::adapters::contract::tests::helpers::live;
use crate::adapters::contract::tests::test_types::{LiveTypeTestCase, NewestByTestCase};
use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::column_types::models::{ColumnType, Warehouse};
use crate::schema_plan::models::{ColumnOrigin, DesiredColumn};

#[test]
fn given_a_reported_column_type_when_reading_it_back_then_it_maps_to_the_portable_type() {
    let test_cases = [
        LiveTypeTestCase {
            description: "Snowflake NUMBER(38,0) is int",
            live: live("NUMBER", Some(38), Some(0), None),
            warehouse: Warehouse::Snowflake,
            expected_type: ColumnType::Int,
        },
        LiveTypeTestCase {
            description: "Snowflake NUMBER(18,2) is a decimal",
            live: live("NUMBER", Some(18), Some(2), None),
            warehouse: Warehouse::Snowflake,
            expected_type: ColumnType::Decimal {
                precision: 18,
                scale: 2,
            },
        },
        LiveTypeTestCase {
            description: "Snowflake default-length TEXT is text",
            live: live("TEXT", None, None, Some(16_777_216)),
            warehouse: Warehouse::Snowflake,
            expected_type: ColumnType::Text,
        },
        LiveTypeTestCase {
            description: "Snowflake TEXT with a length is varchar",
            live: live("TEXT", None, None, Some(36)),
            warehouse: Warehouse::Snowflake,
            expected_type: ColumnType::Varchar(36),
        },
        LiveTypeTestCase {
            description: "Snowflake VARIANT is json",
            live: live("VARIANT", None, None, None),
            warehouse: Warehouse::Snowflake,
            expected_type: ColumnType::Json,
        },
        LiveTypeTestCase {
            description: "an unknown Snowflake type is native",
            live: live("GEOGRAPHY", None, None, None),
            warehouse: Warehouse::Snowflake,
            expected_type: ColumnType::Native("GEOGRAPHY".to_owned()),
        },
        LiveTypeTestCase {
            description: "DuckDB DECIMAL(10,2)",
            live: live("DECIMAL(10,2)", Some(10), Some(2), None),
            warehouse: Warehouse::DuckDb,
            expected_type: ColumnType::Decimal {
                precision: 10,
                scale: 2,
            },
        },
        LiveTypeTestCase {
            description: "DuckDB TIMESTAMP is timestamp_ntz",
            live: live("TIMESTAMP", None, None, None),
            warehouse: Warehouse::DuckDb,
            expected_type: ColumnType::TimestampNtz,
        },
        LiveTypeTestCase {
            description: "DuckDB TIMESTAMP WITH TIME ZONE is timestamp_tz",
            live: live("TIMESTAMP WITH TIME ZONE", None, None, None),
            warehouse: Warehouse::DuckDb,
            expected_type: ColumnType::TimestampTz,
        },
        LiveTypeTestCase {
            description: "Databricks bigint is int",
            live: live("bigint", None, None, None),
            warehouse: Warehouse::Databricks,
            expected_type: ColumnType::Int,
        },
        LiveTypeTestCase {
            description: "Databricks decimal(18,2) is a decimal",
            live: live("decimal(18,2)", Some(18), Some(2), None),
            warehouse: Warehouse::Databricks,
            expected_type: ColumnType::Decimal {
                precision: 18,
                scale: 2,
            },
        },
        LiveTypeTestCase {
            description: "Databricks varchar(10) keeps its length",
            live: live("varchar(10)", None, None, Some(0)),
            warehouse: Warehouse::Databricks,
            expected_type: ColumnType::Varchar(10),
        },
        LiveTypeTestCase {
            description: "Databricks timestamp is timestamp_tz and timestamp_ntz is timestamp_ntz",
            live: live("timestamp_ntz", None, None, None),
            warehouse: Warehouse::Databricks,
            expected_type: ColumnType::TimestampNtz,
        },
        LiveTypeTestCase {
            description: "Databricks timestamp is an instant",
            live: live("timestamp", None, None, None),
            warehouse: Warehouse::Databricks,
            expected_type: ColumnType::TimestampTz,
        },
        LiveTypeTestCase {
            description: "Databricks array<string> is an array of text",
            live: live("array<string>", None, None, None),
            warehouse: Warehouse::Databricks,
            expected_type: ColumnType::Array(Box::new(ColumnType::Text)),
        },
        LiveTypeTestCase {
            description: "Databricks array of maps passes through as native",
            live: live("array<map<string,int>>", None, None, None),
            warehouse: Warehouse::Databricks,
            expected_type: ColumnType::Native("array<map<string,int>>".to_owned()),
        },
        LiveTypeTestCase {
            description: "Postgres numeric(10,2)[] takes the element's precision and scale from its text",
            live: live("numeric(10,2)[]", None, None, None),
            warehouse: Warehouse::Postgres,
            expected_type: ColumnType::Array(Box::new(ColumnType::Decimal {
                precision: 10,
                scale: 2,
            })),
        },
        LiveTypeTestCase {
            description: "Postgres timestamp with time zone[] is an array of instants",
            live: live("timestamp with time zone[]", None, None, None),
            warehouse: Warehouse::Postgres,
            expected_type: ColumnType::Array(Box::new(ColumnType::TimestampTz)),
        },
        LiveTypeTestCase {
            description: "DuckDB BIGINT[] is an array of int",
            live: live("BIGINT[]", None, None, None),
            warehouse: Warehouse::DuckDb,
            expected_type: ColumnType::Array(Box::new(ColumnType::Int)),
        },
        LiveTypeTestCase {
            description: "ClickHouse Array(Nullable(Date32)) is an array of dates",
            live: live("Array(Nullable(Date32))", None, None, None),
            warehouse: Warehouse::ClickHouse,
            expected_type: ColumnType::Array(Box::new(ColumnType::Date)),
        },
        LiveTypeTestCase {
            description: "BigQuery reports a repeated NUMERIC's precision and scale on the column",
            live: live("ARRAY<NUMERIC>", Some(10), Some(2), None),
            warehouse: Warehouse::BigQuery,
            expected_type: ColumnType::Array(Box::new(ColumnType::Decimal {
                precision: 10,
                scale: 2,
            })),
        },
        LiveTypeTestCase {
            description: "BigQuery's legacy INTEGER is int",
            live: live("INTEGER", None, None, None),
            warehouse: Warehouse::BigQuery,
            expected_type: ColumnType::Int,
        },
        LiveTypeTestCase {
            description: "BigQuery NUMERIC without parameters is decimal(38,9)",
            live: live("NUMERIC", None, None, None),
            warehouse: Warehouse::BigQuery,
            expected_type: ColumnType::Decimal {
                precision: 38,
                scale: 9,
            },
        },
        LiveTypeTestCase {
            description: "BigQuery BIGNUMERIC past 38 digits passes through as native",
            live: live("BIGNUMERIC", Some(40), Some(2), None),
            warehouse: Warehouse::BigQuery,
            expected_type: ColumnType::Native("BIGNUMERIC".to_owned()),
        },
        LiveTypeTestCase {
            description: "BigQuery STRING with a maxLength keeps its length",
            live: live("STRING", None, None, Some(10)),
            warehouse: Warehouse::BigQuery,
            expected_type: ColumnType::Varchar(10),
        },
        LiveTypeTestCase {
            description: "BigQuery DATETIME is timestamp_ntz",
            live: live("DATETIME", None, None, None),
            warehouse: Warehouse::BigQuery,
            expected_type: ColumnType::TimestampNtz,
        },
        LiveTypeTestCase {
            description: "BigQuery RECORD passes through as native",
            live: live("RECORD", None, None, None),
            warehouse: Warehouse::BigQuery,
            expected_type: ColumnType::Native("RECORD".to_owned()),
        },
        LiveTypeTestCase {
            description: "ClickHouse DateTime64 with a zone is timestamp_tz, under its Nullable wrapper",
            live: live("Nullable(DateTime64(6, 'UTC'))", None, None, None),
            warehouse: Warehouse::ClickHouse,
            expected_type: ColumnType::TimestampTz,
        },
        LiveTypeTestCase {
            description: "ClickHouse DateTime64 without a zone is timestamp_ntz",
            live: live("DateTime64(6)", None, None, None),
            warehouse: Warehouse::ClickHouse,
            expected_type: ColumnType::TimestampNtz,
        },
        LiveTypeTestCase {
            description: "ClickHouse Decimal64(4) is decimal(18,4)",
            live: live("Nullable(Decimal64(4))", None, None, None),
            warehouse: Warehouse::ClickHouse,
            expected_type: ColumnType::Decimal {
                precision: 18,
                scale: 4,
            },
        },
        LiveTypeTestCase {
            description: "ClickHouse LowCardinality(Nullable(String)) is text",
            live: live("LowCardinality(Nullable(String))", None, None, None),
            warehouse: Warehouse::ClickHouse,
            expected_type: ColumnType::Text,
        },
        LiveTypeTestCase {
            description: "ClickHouse Int32 is int32, so a 64-bit source widens it rather than wrap",
            live: live("Nullable(Int32)", None, None, None),
            warehouse: Warehouse::ClickHouse,
            expected_type: ColumnType::Int32,
        },
        LiveTypeTestCase {
            description: "ClickHouse UInt32 holds no negative int32, so it stays native",
            live: live("UInt32", None, None, None),
            warehouse: Warehouse::ClickHouse,
            expected_type: ColumnType::Native("UInt32".to_owned()),
        },
        LiveTypeTestCase {
            description: "DuckDB INTEGER is int32, not the 64-bit int",
            live: live("INTEGER", None, None, None),
            warehouse: Warehouse::DuckDb,
            expected_type: ColumnType::Int32,
        },
        LiveTypeTestCase {
            description: "DuckDB USMALLINT fits int32",
            live: live("USMALLINT", None, None, None),
            warehouse: Warehouse::DuckDb,
            expected_type: ColumnType::Int32,
        },
        LiveTypeTestCase {
            description: "DuckDB UINTEGER needs the 64-bit int",
            live: live("UINTEGER", None, None, None),
            warehouse: Warehouse::DuckDb,
            expected_type: ColumnType::Int,
        },
        LiveTypeTestCase {
            description: "Postgres integer is int32",
            live: live("integer", None, None, None),
            warehouse: Warehouse::Postgres,
            expected_type: ColumnType::Int32,
        },
        LiveTypeTestCase {
            description: "Databricks int is int32",
            live: live("int", None, None, None),
            warehouse: Warehouse::Databricks,
            expected_type: ColumnType::Int32,
        },
        LiveTypeTestCase {
            description: "a DuckDB INTEGER array keeps int elements, as arrays never widen",
            live: live("INTEGER[]", None, None, None),
            warehouse: Warehouse::DuckDb,
            expected_type: ColumnType::Array(Box::new(ColumnType::Int)),
        },
        LiveTypeTestCase {
            description: "ClickHouse UInt16 holds no negative smallint, so it stays native",
            live: live("UInt16", None, None, None),
            warehouse: Warehouse::ClickHouse,
            expected_type: ColumnType::Native("UInt16".to_owned()),
        },
        LiveTypeTestCase {
            description: "ClickHouse Date holds only 1970 on, so it stays native rather than be a date",
            live: live("Nullable(Date)", None, None, None),
            warehouse: Warehouse::ClickHouse,
            expected_type: ColumnType::Native("Nullable(Date)".to_owned()),
        },
        LiveTypeTestCase {
            description: "ClickHouse DateTime64(3) drops microseconds, so it stays native",
            live: live("DateTime64(3, 'UTC')", None, None, None),
            warehouse: Warehouse::ClickHouse,
            expected_type: ColumnType::Native("DateTime64(3, 'UTC')".to_owned()),
        },
        LiveTypeTestCase {
            description: "ClickHouse Array of elements that cannot be NULL passes through as native",
            live: live("Array(Int64)", None, None, None),
            warehouse: Warehouse::ClickHouse,
            expected_type: ColumnType::Native("Array(Int64)".to_owned()),
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            sql_adapter(test_case.warehouse).live_type(&test_case.live),
            test_case.expected_type,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_newest_by_column_type_when_planning_then_only_types_the_warehouse_can_order_pass() {
    let test_cases = [
        NewestByTestCase {
            description: "BigQuery can't order GEOGRAPHY",
            warehouse: Warehouse::BigQuery,
            column_type: ColumnType::Native("GEOGRAPHY".to_owned()),
            expected_problem: "newest_by column version is native(\"GEOGRAPHY\"), which BigQuery can't order to say which row is newer; pin a portable type for it in columns, or name another column",
        },
        NewestByTestCase {
            description: "BigQuery can't order a STRUCT, whatever its fields",
            warehouse: Warehouse::BigQuery,
            column_type: ColumnType::Native("STRUCT<a INT64>".to_owned()),
            expected_problem: "which BigQuery can't order",
        },
        NewestByTestCase {
            description: "BigQuery orders INTERVAL, a native type with no portable twin",
            warehouse: Warehouse::BigQuery,
            column_type: ColumnType::Native("INTERVAL".to_owned()),
            expected_problem: "",
        },
        NewestByTestCase {
            description: "Snowflake can't order a semi-structured ARRAY",
            warehouse: Warehouse::Snowflake,
            column_type: ColumnType::Native("ARRAY".to_owned()),
            expected_problem: "which Snowflake can't order",
        },
        NewestByTestCase {
            description: "Snowflake orders a structured ARRAY",
            warehouse: Warehouse::Snowflake,
            column_type: ColumnType::Native("ARRAY(NUMBER)".to_owned()),
            expected_problem: "",
        },
        NewestByTestCase {
            description: "Snowflake can't order VARIANT, even spelt in lower case",
            warehouse: Warehouse::Snowflake,
            column_type: ColumnType::Native("variant".to_owned()),
            expected_problem: "which Snowflake can't order",
        },
        NewestByTestCase {
            description: "Databricks can't order a MAP",
            warehouse: Warehouse::Databricks,
            column_type: ColumnType::Native("MAP<STRING, INT>".to_owned()),
            expected_problem: "which Databricks can't order",
        },
        NewestByTestCase {
            description: "Databricks orders a STRUCT",
            warehouse: Warehouse::Databricks,
            column_type: ColumnType::Native("STRUCT<a: INT>".to_owned()),
            expected_problem: "",
        },
        NewestByTestCase {
            description: "ClickHouse can't order a Variant inside Nullable",
            warehouse: Warehouse::ClickHouse,
            column_type: ColumnType::Native("Nullable(Variant(String, UInt64))".to_owned()),
            expected_problem: "which ClickHouse can't order",
        },
        NewestByTestCase {
            description: "ClickHouse orders a LowCardinality string",
            warehouse: Warehouse::ClickHouse,
            column_type: ColumnType::Native("LowCardinality(String)".to_owned()),
            expected_problem: "",
        },
        NewestByTestCase {
            description: "Postgres can't order xml",
            warehouse: Warehouse::Postgres,
            column_type: ColumnType::Native("xml".to_owned()),
            expected_problem: "which Postgres can't order",
        },
        NewestByTestCase {
            description: "Postgres orders jsonb",
            warehouse: Warehouse::Postgres,
            column_type: ColumnType::Native("jsonb".to_owned()),
            expected_problem: "",
        },
        NewestByTestCase {
            description: "DuckDB documents no native type it can't order",
            warehouse: Warehouse::DuckDb,
            column_type: ColumnType::Native("UNION(a INTEGER, b VARCHAR)".to_owned()),
            expected_problem: "",
        },
        NewestByTestCase {
            description: "JSON has no order on any warehouse",
            warehouse: Warehouse::DuckDb,
            column_type: ColumnType::Json,
            expected_problem: "newest_by column version is json, which has no order",
        },
    ];
    for test_case in &test_cases {
        let columns = [DesiredColumn {
            name: "Version".to_owned(),
            column_type: test_case.column_type.clone(),
            origin: ColumnOrigin::Pinned,
        }];
        let problem = newest_by_problem(sql_adapter(test_case.warehouse), &columns, "version");
        let problem = problem.unwrap_or_default();
        assert!(
            problem.contains(test_case.expected_problem)
                && problem.is_empty() == test_case.expected_problem.is_empty(),
            "{}: {problem}",
            test_case.description
        );
    }
}
