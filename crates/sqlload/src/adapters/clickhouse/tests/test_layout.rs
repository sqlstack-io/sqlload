use std::collections::BTreeMap;

use crate::adapters::clickhouse::_helpers::dialect::layout::{layout_clauses, retyped_definition};
use crate::adapters::clickhouse::tests::test_types::{
    LayoutProblemsTestCase, LayoutTestCase, ReloadKeyTestCase, RetypedDefinitionTestCase,
};
use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::column_types::models::{ColumnType, Warehouse};
use crate::loader::models::TableLayout;
use crate::project::models::LayoutSetting;
use crate::schema_plan::constants::KEY_HOLDER;
use crate::schema_plan::main::reload_key_problem::reload_key_problem;
use crate::schema_plan::models::{ColumnOrigin, DesiredColumn, LiveColumn};

/// A table as ClickHouse's `SHOW CREATE TABLE` prints it, with a comment, a codec, an index, a projection, a partition key, a sorting key on two columns and a table comment.
const DEFINITION: &str = "CREATE TABLE k.t
(
    `id` Nullable(Decimal(10, 0)),
    `odd name` Nullable(String) COMMENT 'c, d',
    `day` Nullable(Date32),
    `qty` Nullable(Int64) CODEC(ZSTD(1)),
    INDEX qi qty TYPE minmax GRANULARITY 1,
    PROJECTION p
    (
        SELECT
            day,
            count()
        GROUP BY day
    )
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(day)
ORDER BY (id, `odd name`)
SETTINGS allow_nullable_key = 1, index_granularity = 1024
COMMENT 'tc'";

#[test]
fn given_a_table_layout_when_creating_a_clickhouse_table_then_its_engine_keys_and_settings_follow_it()
 {
    let test_cases = [
        LayoutTestCase {
            description: "no layout and no key: an unsorted MergeTree table, needing no nullable-key setting",
            layout: TableLayout::default(),
            unique_key: &[],
            expected_clauses: "ENGINE = MergeTree ORDER BY tuple()",
        },
        LayoutTestCase {
            description: "no order_by: sorted by the unique key, whose Nullable columns need allow_nullable_key",
            layout: TableLayout::default(),
            unique_key: &["id", "Region"],
            expected_clauses: "ENGINE = MergeTree ORDER BY (`id`, `Region`) SETTINGS allow_nullable_key = 1",
        },
        LayoutTestCase {
            description: "every field as written, expressions unquoted; an explicit allow_nullable_key is kept as set",
            layout: TableLayout {
                engine: Some("ReplacingMergeTree".to_owned()),
                order_by: Some(vec!["event_id".to_owned(), "toDate(event_time)".to_owned()]),
                partition_by: Some("toYYYYMM(event_date)".to_owned()),
                cluster_by: None,
                primary_key: Some(vec!["event_id".to_owned()]),
                table_settings: BTreeMap::from([
                    ("index_granularity".to_owned(), LayoutSetting::Integer(4096)),
                    ("allow_nullable_key".to_owned(), LayoutSetting::Bool(false)),
                ]),
                relayout: false,
            },
            unique_key: &["id"],
            expected_clauses: "ENGINE = ReplacingMergeTree ORDER BY (event_id, toDate(event_time)) PARTITION BY toYYYYMM(event_date) PRIMARY KEY (event_id) SETTINGS allow_nullable_key = 0, index_granularity = 4096",
        },
        LayoutTestCase {
            description: "a partition alone needs the nullable-key setting too; a text setting is quoted with backslash escapes",
            layout: TableLayout {
                partition_by: Some("toYYYYMM(day)".to_owned()),
                table_settings: BTreeMap::from([(
                    "storage_policy".to_owned(),
                    LayoutSetting::Text("it's".to_owned()),
                )]),
                ..TableLayout::default()
            },
            unique_key: &[],
            expected_clauses: "ENGINE = MergeTree ORDER BY tuple() PARTITION BY toYYYYMM(day) SETTINGS allow_nullable_key = 1, storage_policy = 'it\\'s'",
        },
    ];
    for test_case in test_cases {
        let unique_key: Vec<String> = test_case
            .unique_key
            .iter()
            .map(|key| (*key).to_owned())
            .collect();
        assert_eq!(
            layout_clauses(&test_case.layout, &unique_key),
            test_case.expected_clauses,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_layout_when_planning_then_only_clickhouse_takes_it_and_only_with_a_mergetree_engine() {
    let engine = |name: &str| TableLayout {
        engine: Some(name.to_owned()),
        ..TableLayout::default()
    };
    let refused = "SQLLoad loads ClickHouse tables of the MergeTree family on one server";
    let test_cases = [
        LayoutProblemsTestCase {
            description: "a ReplacingMergeTree engine is taken",
            warehouse: Warehouse::ClickHouse,
            layout: engine("ReplacingMergeTree(version)"),
            expected_problem: None,
        },
        LayoutProblemsTestCase {
            description: "ClickHouse Cloud's SharedMergeTree is taken",
            warehouse: Warehouse::ClickHouse,
            layout: engine("SharedMergeTree"),
            expected_problem: None,
        },
        LayoutProblemsTestCase {
            description: "a replicated engine is refused",
            warehouse: Warehouse::ClickHouse,
            layout: engine("ReplicatedMergeTree('/t', '{replica}')"),
            expected_problem: Some(refused),
        },
        LayoutProblemsTestCase {
            description: "an engine outside the MergeTree family is refused",
            warehouse: Warehouse::ClickHouse,
            layout: engine("Log"),
            expected_problem: Some(refused),
        },
        LayoutProblemsTestCase {
            description: "a distributed table is refused",
            warehouse: Warehouse::ClickHouse,
            layout: engine("Distributed(c, d, t)"),
            expected_problem: Some(refused),
        },
        LayoutProblemsTestCase {
            description: "another warehouse refuses any layout setting",
            warehouse: Warehouse::Snowflake,
            layout: TableLayout {
                partition_by: Some("toYYYYMM(day)".to_owned()),
                ..TableLayout::default()
            },
            expected_problem: Some(
                "engine, order_by, partition_by, cluster_by, primary_key and table_settings lay out ClickHouse and BigQuery tables; Snowflake tables take none",
            ),
        },
        LayoutProblemsTestCase {
            description: "another warehouse takes an empty layout",
            warehouse: Warehouse::Snowflake,
            layout: TableLayout::default(),
            expected_problem: None,
        },
    ];
    for test_case in test_cases {
        let problems = sql_adapter(test_case.warehouse).layout_problems(&test_case.layout);
        assert_eq!(
            problems.len(),
            usize::from(test_case.expected_problem.is_some()),
            "{}: {problems:?}",
            test_case.description
        );
        assert!(
            problems.iter().all(|problem| test_case
                .expected_problem
                .is_some_and(|expected| problem.contains(expected))),
            "{}: {problems:?}",
            test_case.description
        );
    }
}

#[test]
fn given_a_tables_definition_when_a_reload_retypes_its_columns_then_only_their_types_and_the_name_change()
 {
    let test_cases = [
        RetypedDefinitionTestCase {
            description: "a widened key column takes its new type; its neighbours, the index, the projection, the keys, the settings and the comments stay",
            retyped: &[("`id`", "Nullable(Decimal(20, 0))")],
            expected_definition: "CREATE TABLE k.`t__build`
(
    `id` Nullable(Decimal(20, 0)),
    `odd name` Nullable(String) COMMENT 'c, d',
    `day` Nullable(Date32),
    `qty` Nullable(Int64) CODEC(ZSTD(1)),
    INDEX qi qty TYPE minmax GRANULARITY 1,
    PROJECTION p
    (
        SELECT
            day,
            count()
        GROUP BY day
    )
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(day)
ORDER BY (id, `odd name`)
SETTINGS allow_nullable_key = 1, index_granularity = 1024
COMMENT 'tc'",
            expected_unmatched: &[],
        },
        RetypedDefinitionTestCase {
            description: "a quoted name with a space keeps its comment, and a codec stays after a retyped column; a column named in a projection's query is left alone",
            retyped: &[
                ("`odd name`", "Nullable(String)"),
                ("`qty`", "Nullable(Decimal(38, 0))"),
                ("`day`", "Nullable(DateTime64(6, 'UTC'))"),
            ],
            expected_definition: "CREATE TABLE k.`t__build`
(
    `id` Nullable(Decimal(10, 0)),
    `odd name` Nullable(String) COMMENT 'c, d',
    `day` Nullable(DateTime64(6, 'UTC')),
    `qty` Nullable(Decimal(38, 0)) CODEC(ZSTD(1)),
    INDEX qi qty TYPE minmax GRANULARITY 1,
    PROJECTION p
    (
        SELECT
            day,
            count()
        GROUP BY day
    )
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(day)
ORDER BY (id, `odd name`)
SETTINGS allow_nullable_key = 1, index_granularity = 1024
COMMENT 'tc'",
            expected_unmatched: &[],
        },
        RetypedDefinitionTestCase {
            description: "a column no line defines, such as a Nested sub-column, is returned unmatched beside the retyped key column, so the caller still changes its type",
            retyped: &[
                ("`id`", "Nullable(Decimal(20, 0))"),
                ("`n.a`", "Array(Nullable(Int64))"),
            ],
            expected_definition: "CREATE TABLE k.`t__build`
(
    `id` Nullable(Decimal(20, 0)),
    `odd name` Nullable(String) COMMENT 'c, d',
    `day` Nullable(Date32),
    `qty` Nullable(Int64) CODEC(ZSTD(1)),
    INDEX qi qty TYPE minmax GRANULARITY 1,
    PROJECTION p
    (
        SELECT
            day,
            count()
        GROUP BY day
    )
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(day)
ORDER BY (id, `odd name`)
SETTINGS allow_nullable_key = 1, index_granularity = 1024
COMMENT 'tc'",
            expected_unmatched: &["`n.a`"],
        },
    ];
    for test_case in test_cases {
        let retyped: Vec<(String, String)> = test_case
            .retyped
            .iter()
            .map(|(column, planned)| ((*column).to_owned(), (*planned).to_owned()))
            .collect();
        let (definition, unmatched) = retyped_definition("k.`t__build`", DEFINITION, &retyped);
        assert_eq!(
            (definition.as_str(), unmatched),
            (
                test_case.expected_definition,
                test_case
                    .expected_unmatched
                    .iter()
                    .map(|column| (*column).to_owned())
                    .collect::<Vec<_>>()
            ),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_reload_retyping_a_clickhouse_key_column_when_planning_then_only_a_type_no_key_holds_is_refused()
 {
    let test_cases = [
        ReloadKeyTestCase {
            description: "a widened decimal can key the rebuilt table",
            pinned: ColumnType::Decimal {
                precision: 38,
                scale: 0,
            },
            expected_problem: None,
        },
        ReloadKeyTestCase {
            description: "a native JSON column can key no ClickHouse table, so the reload is refused naming why",
            pinned: ColumnType::Native("JSON".to_owned()),
            expected_problem: Some(
                "id is in one of the table's keys, and ClickHouse allows no JSON, Variant, Dynamic or Object column in a key, so --reload can't rebuild the table with it as JSON; pin the table's type (columns = { id = \"int\" }), or drop the table and load",
            ),
        },
    ];
    for test_case in test_cases {
        let live = [LiveColumn {
            name: "id".to_owned(),
            column_type: ColumnType::Int,
            fraction_digits: None,
            held_by: Some(KEY_HOLDER.to_owned()),
        }];
        let desired = [DesiredColumn {
            name: "id".to_owned(),
            column_type: test_case.pinned.clone(),
            origin: ColumnOrigin::Pinned,
        }];
        assert_eq!(
            reload_key_problem(Warehouse::ClickHouse, &live, &desired).as_deref(),
            test_case.expected_problem,
            "{}",
            test_case.description
        );
    }
}
