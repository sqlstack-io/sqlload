use crate::adapters::contract::models::CursorQuery;
use crate::adapters::contract::tests::helpers::{accounts, columns};
use crate::adapters::contract::tests::test_types::{
    MaxCursorTestCase, PartitionFilterProbeTestCase, StagedMinimumTestCase,
};
use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::column_types::models::{ColumnType, Warehouse};

#[test]
fn given_a_cursor_when_rendering_its_maximum_query_then_only_constant_columns_scope_it() {
    let test_cases = [
        MaxCursorTestCase {
            description: "without constant columns the whole table counts, as before",
            warehouse: Warehouse::DuckDb,
            scope: vec![],
            coalesce: vec![],
            expected_query: "SELECT \"__sqlload_rows\" || COALESCE(',' || \"__sqlload_maximum\", '') FROM (SELECT CAST(COUNT(*) AS VARCHAR) AS \"__sqlload_rows\" FROM (SELECT 1 AS \"__sqlload_one\" FROM \"raw\".\"app__accounts\" LIMIT 1) AS \"__sqlload_first\") AS \"__sqlload_counted\", (SELECT CAST(epoch_us(MAX(\"updated_at\")) AS VARCHAR) AS \"__sqlload_maximum\" FROM \"raw\".\"app__accounts\") AS \"__sqlload_maximal\"",
        },
        MaxCursorTestCase {
            description: "each constant column keeps only its value's rows, the literal cast to its type",
            warehouse: Warehouse::DuckDb,
            scope: vec![
                ("tenant_id".to_owned(), ColumnType::Text, "it's".to_owned()),
                ("shard".to_owned(), ColumnType::Int, "7".to_owned()),
            ],
            coalesce: vec![],
            expected_query: "SELECT \"__sqlload_rows\" || COALESCE(',' || \"__sqlload_maximum\", '') FROM (SELECT CAST(COUNT(*) AS VARCHAR) AS \"__sqlload_rows\" FROM (SELECT 1 AS \"__sqlload_one\" FROM \"raw\".\"app__accounts\" WHERE \"tenant_id\" = CAST('it''s' AS VARCHAR) AND \"shard\" = CAST('7' AS BIGINT) LIMIT 1) AS \"__sqlload_first\") AS \"__sqlload_counted\", (SELECT CAST(epoch_us(MAX(\"updated_at\")) AS VARCHAR) AS \"__sqlload_maximum\" FROM \"raw\".\"app__accounts\" WHERE \"tenant_id\" = CAST('it''s' AS VARCHAR) AND \"shard\" = CAST('7' AS BIGINT)) AS \"__sqlload_maximal\"",
        },
        MaxCursorTestCase {
            description: "the scope takes each warehouse's quoting and types",
            warehouse: Warehouse::BigQuery,
            scope: vec![("tenant_id".to_owned(), ColumnType::Text, "a".to_owned())],
            coalesce: vec![],
            expected_query: "SELECT `__sqlload_rows` || COALESCE(',' || `__sqlload_maximum`, '') FROM (SELECT CAST(COUNT(*) AS STRING) AS `__sqlload_rows` FROM (SELECT 1 AS `__sqlload_one` FROM `raw`.`app__accounts` WHERE `tenant_id` = CAST('a' AS STRING) LIMIT 1) AS `__sqlload_first`) AS `__sqlload_counted`, (SELECT CAST(UNIX_MICROS(MAX(`updated_at`)) AS STRING) AS `__sqlload_maximum` FROM `raw`.`app__accounts` WHERE `tenant_id` = CAST('a' AS STRING)) AS `__sqlload_maximal`",
        },
        MaxCursorTestCase {
            description: "a coalesced cursor's maximum is of the first set column of each row, as the source filter reads it",
            warehouse: Warehouse::DuckDb,
            scope: vec![],
            coalesce: vec!["created_at".to_owned()],
            expected_query: "SELECT \"__sqlload_rows\" || COALESCE(',' || \"__sqlload_maximum\", '') FROM (SELECT CAST(COUNT(*) AS VARCHAR) AS \"__sqlload_rows\" FROM (SELECT 1 AS \"__sqlload_one\" FROM \"raw\".\"app__accounts\" LIMIT 1) AS \"__sqlload_first\") AS \"__sqlload_counted\", (SELECT CAST(epoch_us(MAX(COALESCE(\"updated_at\", \"created_at\"))) AS VARCHAR) AS \"__sqlload_maximum\" FROM \"raw\".\"app__accounts\") AS \"__sqlload_maximal\"",
        },
        MaxCursorTestCase {
            description: "a coalesced cursor takes Snowflake's quoting",
            warehouse: Warehouse::Snowflake,
            scope: vec![],
            coalesce: vec!["created_at".to_owned()],
            expected_query: "SELECT \"__SQLLOAD_ROWS\" || COALESCE(',' || \"__SQLLOAD_MAXIMUM\", '') FROM (SELECT CAST(COUNT(*) AS VARCHAR) AS \"__SQLLOAD_ROWS\" FROM (SELECT 1 AS \"__SQLLOAD_ONE\" FROM \"RAW\".\"APP__ACCOUNTS\" LIMIT 1) AS \"__SQLLOAD_FIRST\") AS \"__SQLLOAD_COUNTED\", (SELECT TO_VARCHAR(DATE_PART(epoch_microsecond, MAX(COALESCE(\"UPDATED_AT\", \"CREATED_AT\")))) AS \"__SQLLOAD_MAXIMUM\" FROM \"RAW\".\"APP__ACCOUNTS\") AS \"__SQLLOAD_MAXIMAL\"",
        },
        MaxCursorTestCase {
            description: "a coalesced cursor takes BigQuery's quoting",
            warehouse: Warehouse::BigQuery,
            scope: vec![],
            coalesce: vec!["created_at".to_owned()],
            expected_query: "SELECT `__sqlload_rows` || COALESCE(',' || `__sqlload_maximum`, '') FROM (SELECT CAST(COUNT(*) AS STRING) AS `__sqlload_rows` FROM (SELECT 1 AS `__sqlload_one` FROM `raw`.`app__accounts` LIMIT 1) AS `__sqlload_first`) AS `__sqlload_counted`, (SELECT CAST(UNIX_MICROS(MAX(COALESCE(`updated_at`, `created_at`))) AS STRING) AS `__sqlload_maximum` FROM `raw`.`app__accounts`) AS `__sqlload_maximal`",
        },
        MaxCursorTestCase {
            description: "ClickHouse counts the rows beside the maximum in its own spelling, a NULL maximum leaving the row probe alone",
            warehouse: Warehouse::ClickHouse,
            scope: vec![("tenant_id".to_owned(), ColumnType::Text, "a".to_owned())],
            coalesce: vec![],
            expected_query: "SELECT `__sqlload_rows` || COALESCE(',' || `__sqlload_maximum`, '') FROM (SELECT CAST(COUNT(*) AS VARCHAR) AS `__sqlload_rows` FROM (SELECT 1 AS `__sqlload_one` FROM `raw`.`app__accounts` WHERE `tenant_id` = CAST('a' AS Nullable(String)) LIMIT 1) AS `__sqlload_first`) AS `__sqlload_counted`, (SELECT toString(toUnixTimestamp64Micro(toDateTime64(MAX(`updated_at`), 6))) AS `__sqlload_maximum` FROM `raw`.`app__accounts` WHERE `tenant_id` = CAST('a' AS Nullable(String))) AS `__sqlload_maximal`",
        },
        MaxCursorTestCase {
            description: "Postgres probes for a row beside the maximum, never counting the table, so MAX can use an index",
            warehouse: Warehouse::Postgres,
            scope: vec![],
            coalesce: vec![],
            expected_query: "SELECT \"__sqlload_rows\" || COALESCE(',' || \"__sqlload_maximum\", '') FROM (SELECT CAST(COUNT(*) AS VARCHAR) AS \"__sqlload_rows\" FROM (SELECT 1 AS \"__sqlload_one\" FROM \"raw\".\"app__accounts\" LIMIT 1) AS \"__sqlload_first\") AS \"__sqlload_counted\", (SELECT CAST(CAST(EXTRACT(EPOCH FROM date_trunc('second', MAX(\"updated_at\"))) AS bigint) * 1000000 + CAST(EXTRACT(MICROSECONDS FROM MAX(\"updated_at\")) AS bigint) % 1000000 AS text) AS \"__sqlload_maximum\" FROM \"raw\".\"app__accounts\") AS \"__sqlload_maximal\"",
        },
    ];
    for test_case in test_cases {
        let query = sql_adapter(test_case.warehouse).render_max_cursor(&CursorQuery {
            table: &accounts(),
            column: "updated_at",
            coalesce: &test_case.coalesce,
            column_type: &ColumnType::TimestampTz,
            lookback: None,
            scope: &test_case.scope,
            layout: &crate::loader::models::TableLayout::default(),
        });
        assert_eq!(
            query.map(|read| read.sql).as_deref(),
            Some(test_case.expected_query),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_staged_rows_when_rendering_their_smallest_cursor_query_then_it_reads_back_as_a_maximum_does()
 {
    let test_cases = [
        StagedMinimumTestCase {
            description: "DuckDB reads the staged rows' MIN as the epoch microseconds a maximum reads as",
            warehouse: Warehouse::DuckDb,
            expected_query: "SELECT CAST(epoch_us(MAX(\"__sqlload_minimum\")) AS VARCHAR) FROM (SELECT MIN(\"updated_at\") AS \"__sqlload_minimum\" FROM \"raw\".\"app__accounts\") AS \"__sqlload_staged\"",
        },
        StagedMinimumTestCase {
            description: "ClickHouse reads it in its own spelling",
            warehouse: Warehouse::ClickHouse,
            expected_query: "SELECT toString(toUnixTimestamp64Micro(toDateTime64(MAX(`__sqlload_minimum`), 6))) FROM (SELECT MIN(`updated_at`) AS `__sqlload_minimum` FROM `raw`.`app__accounts`) AS `__sqlload_staged`",
        },
    ];
    let column = columns()
        .into_iter()
        .find(|column| column.name == "updated_at")
        .expect("the accounts have updated_at");
    for test_case in test_cases {
        let query = sql_adapter(test_case.warehouse).render_staged_minimum(&accounts(), &column);
        assert_eq!(
            query.sql, test_case.expected_query,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_bigquery_table_that_requires_a_partition_filter_when_rendering_its_probes_then_every_read_filters_on_the_partition_column()
 {
    let test_cases = [
        PartitionFilterProbeTestCase {
            description: "require_partition_filter: the cursor probe's row check and maximum, and the row check alone, each filter on day",
            filtered: true,
            expected_probe: "SELECT `__sqlload_rows` || COALESCE(',' || `__sqlload_maximum`, '') FROM (SELECT CAST(COUNT(*) AS STRING) AS `__sqlload_rows` FROM (SELECT 1 AS `__sqlload_one` FROM `raw`.`app__accounts` WHERE (`day` IS NOT NULL OR `day` IS NULL) LIMIT 1) AS `__sqlload_first`) AS `__sqlload_counted`, (SELECT FORMAT_DATE('%F', MAX(`day`)) AS `__sqlload_maximum` FROM `raw`.`app__accounts` WHERE (`day` IS NOT NULL OR `day` IS NULL)) AS `__sqlload_maximal`",
            expected_rows: "SELECT CAST(COUNT(*) AS STRING) AS `__sqlload_rows` FROM (SELECT 1 AS `__sqlload_one` FROM `raw`.`app__accounts` WHERE (`day` IS NOT NULL OR `day` IS NULL) LIMIT 1) AS `__sqlload_first`",
        },
        PartitionFilterProbeTestCase {
            description: "a partitioned table without the setting is probed unfiltered",
            filtered: false,
            expected_probe: "SELECT `__sqlload_rows` || COALESCE(',' || `__sqlload_maximum`, '') FROM (SELECT CAST(COUNT(*) AS STRING) AS `__sqlload_rows` FROM (SELECT 1 AS `__sqlload_one` FROM `raw`.`app__accounts` LIMIT 1) AS `__sqlload_first`) AS `__sqlload_counted`, (SELECT FORMAT_DATE('%F', MAX(`day`)) AS `__sqlload_maximum` FROM `raw`.`app__accounts`) AS `__sqlload_maximal`",
            expected_rows: "SELECT CAST(COUNT(*) AS STRING) AS `__sqlload_rows` FROM (SELECT 1 AS `__sqlload_one` FROM `raw`.`app__accounts` LIMIT 1) AS `__sqlload_first`",
        },
    ];
    let adapter = sql_adapter(Warehouse::BigQuery);
    for test_case in test_cases {
        let layout = crate::loader::models::TableLayout {
            partition_by: Some("day".to_owned()),
            table_settings: test_case
                .filtered
                .then(|| {
                    (
                        "require_partition_filter".to_owned(),
                        crate::project::models::LayoutSetting::Bool(true),
                    )
                })
                .into_iter()
                .collect(),
            ..crate::loader::models::TableLayout::default()
        };
        let probe = adapter.render_max_cursor(&CursorQuery {
            table: &accounts(),
            column: "day",
            coalesce: &[],
            column_type: &ColumnType::Date,
            lookback: None,
            scope: &[],
            layout: &layout,
        });
        let rows = adapter.render_table_rows(&accounts(), (&[], &layout));
        assert_eq!(
            (probe.map(|read| read.sql), rows),
            (
                Some(test_case.expected_probe.to_owned()),
                test_case.expected_rows.to_owned()
            ),
            "{}",
            test_case.description
        );
    }
}
