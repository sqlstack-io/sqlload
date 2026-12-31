use crate::adapters::clickhouse::_helpers::dialect::removals::{
    planned_removals, rekeyed_definition, removal_statements, table_objects,
};
use crate::adapters::clickhouse::tests::test_types::{RekeyedDefinitionTestCase, RemovalsTestCase};
use crate::loader::models::TableLayout;
use crate::schema_plan::models::{ColumnChange, Removal, TableKey};

/// A table sorted by `k`, with a computed column, two skip indexes and four projections, as the objects query returns it.
const SERVING: &[[&str; 8]] = &[
    ["column", "k", "", "", "1", "1", "0", "0"],
    ["column", "note", "", "", "0", "0", "0", "0"],
    ["column", "c", "", "", "0", "0", "0", "0"],
    ["column", "v", "", "", "0", "0", "0", "0"],
    [
        "column",
        "total",
        "MATERIALIZED",
        "k * 2",
        "0",
        "0",
        "0",
        "0",
    ],
    ["index", "idx_note", "note", "", "", "", "", ""],
    ["index", "idx_c", "lower(c)", "", "", "", "", ""],
    [
        "projection",
        "by_note",
        "SELECT * ORDER BY note",
        "note",
        "",
        "",
        "",
        "",
    ],
    [
        "projection",
        "by_c",
        "SELECT k, c, `note` ORDER BY c",
        "c",
        "",
        "",
        "",
        "",
    ],
    [
        "projection",
        "agg",
        "SELECT c, sum(v) GROUP BY c",
        "c",
        "",
        "",
        "",
        "",
    ],
    [
        "projection",
        "star",
        "SELECT * ORDER BY c",
        "c",
        "",
        "",
        "",
        "",
    ],
    ["table", "k", "k", "", "", "", "", ""],
];

/// A table sorted by `(note, id)` and partitioned by month of `d`, with no explicit primary key.
const KEYED: &[[&str; 8]] = &[
    ["column", "note", "", "", "1", "1", "0", "0"],
    ["column", "id", "", "", "1", "1", "0", "0"],
    ["column", "d", "", "", "0", "0", "1", "0"],
    ["column", "e", "", "", "0", "0", "0", "0"],
    [
        "table",
        "note, id",
        "note, id",
        "toYYYYMM(d)",
        "",
        "",
        "",
        "",
    ],
];

/// The key lines of [`KEYED_DEFINITION`].
const KEYS: &str = "PARTITION BY toYYYYMM(d)\nPRIMARY KEY (note, id)\nORDER BY (note, id)";

/// A table's `SHOW CREATE TABLE`, partitioned by month of `d` and sorted by `(note, id)`.
const KEYED_DEFINITION: &str = "CREATE TABLE k.t\n(\n    `note` Nullable(String),\n    `id` Int64,\n    `d` Date\n)\nENGINE = MergeTree\nPARTITION BY toYYYYMM(d)\nPRIMARY KEY (note, id)\nORDER BY (note, id)\nSETTINGS index_granularity = 8192";

/// A table sampled by `s`.
const SAMPLED: &[[&str; 8]] = &[
    ["column", "id", "", "", "1", "1", "0", "0"],
    ["column", "s", "", "", "1", "1", "0", "1"],
    [
        "table",
        "id, intHash32(s)",
        "id, intHash32(s)",
        "",
        "intHash32(s)",
        "",
        "",
        "",
    ],
];

#[test]
fn given_a_full_replace_that_no_longer_writes_a_column_when_planning_then_its_objects_are_dropped_rebuilt_or_the_plan_stops()
 {
    let test_cases = [
        RemovalsTestCase {
            description: "an index and a projection on the column are dropped, a projection listing it is rebuilt without it, and SELECT * needs nothing",
            rows: SERVING,
            removed: &["note"],
            layout: TableLayout::default(),
            expected: Ok(&[
                "drop index  idx_note  (on note)",
                "drop projection  by_note  (sorted by note)",
                "rebuild projection  by_c  (without note)",
                "drop column  note",
            ]),
            expected_statements: &[
                "ALTER TABLE b DROP INDEX `idx_note`",
                "ALTER TABLE b DROP PROJECTION `by_note`",
                "ALTER TABLE b DROP PROJECTION `by_c`",
                "ALTER TABLE b DROP COLUMN `note`",
                "ALTER TABLE b ADD PROJECTION `by_c` (SELECT k, c ORDER BY c)",
            ],
        },
        RemovalsTestCase {
            description: "a projection using the column inside an aggregate is dropped, as SQLLoad doesn't rewrite expressions",
            rows: SERVING,
            removed: &["v"],
            layout: TableLayout::default(),
            expected: Ok(&[
                "drop projection  agg  (its query uses v in an expression SQLLoad doesn't rewrite)",
                "drop column  v",
            ]),
            expected_statements: &[
                "ALTER TABLE b DROP PROJECTION `agg`",
                "ALTER TABLE b DROP COLUMN `v`",
            ],
        },
        RemovalsTestCase {
            description: "an index on an expression of the column is dropped, and so is every projection sorted or grouped first by it",
            rows: SERVING,
            removed: &["c"],
            layout: TableLayout::default(),
            expected: Ok(&[
                "drop index  idx_c  (on c)",
                "drop projection  by_c  (sorted by c)",
                "drop projection  agg  (sorted by c)",
                "drop projection  star  (sorted by c)",
                "drop column  c",
            ]),
            expected_statements: &[
                "ALTER TABLE b DROP INDEX `idx_c`",
                "ALTER TABLE b DROP PROJECTION `by_c`",
                "ALTER TABLE b DROP PROJECTION `agg`",
                "ALTER TABLE b DROP PROJECTION `star`",
                "ALTER TABLE b DROP COLUMN `c`",
            ],
        },
        RemovalsTestCase {
            description: "a column ClickHouse computes is kept, so it plans nothing",
            rows: SERVING,
            removed: &["total"],
            layout: TableLayout::default(),
            expected: Ok(&[]),
            expected_statements: &[],
        },
        RemovalsTestCase {
            description: "a column a computed column and the sort key use stops the plan, naming both",
            rows: SERVING,
            removed: &["k"],
            layout: TableLayout::default(),
            expected: Err(
                "cannot drop column k: column total is MATERIALIZED k * 2, which uses it; keep k in the model, or change total yourself; cannot drop column k: the sort key k uses it; set order_by on the sink without it",
            ),
            expected_statements: &[],
        },
        RemovalsTestCase {
            description: "a sort key using the column stops the plan once, its primary key following it",
            rows: KEYED,
            removed: &["note"],
            layout: TableLayout::default(),
            expected: Err(
                "cannot drop column note: the sort key (note, id) uses it; set order_by on the sink without it",
            ),
            expected_statements: &[],
        },
        RemovalsTestCase {
            description: "the sink's own order_by without the column is used, and the primary key follows it",
            rows: KEYED,
            removed: &["note"],
            layout: TableLayout {
                order_by: Some(vec!["id".to_owned()]),
                ..TableLayout::default()
            },
            expected: Ok(&[
                "new sort key  id  (was (note, id))",
                "new primary key  id  (was (note, id))",
                "drop column  note",
            ]),
            expected_statements: &["ALTER TABLE b DROP COLUMN `note`"],
        },
        RemovalsTestCase {
            description: "an order_by that still uses the column stops the plan",
            rows: KEYED,
            removed: &["note"],
            layout: TableLayout {
                order_by: Some(vec!["id".to_owned(), "note".to_owned()]),
                ..TableLayout::default()
            },
            expected: Err("the sort key (note, id) uses it; set order_by on the sink without it"),
            expected_statements: &[],
        },
        RemovalsTestCase {
            description: "a partition key using the column stops the plan unless the sink sets partition_by without it",
            rows: KEYED,
            removed: &["d"],
            layout: TableLayout::default(),
            expected: Err(
                "cannot drop column d: the partition key toYYYYMM(d) uses it; set partition_by on the sink without it",
            ),
            expected_statements: &[],
        },
        RemovalsTestCase {
            description: "the sink's partition_by without the column is used",
            rows: KEYED,
            removed: &["d"],
            layout: TableLayout {
                partition_by: Some("toYYYYMM(e)".to_owned()),
                ..TableLayout::default()
            },
            expected: Ok(&[
                "new partition key  toYYYYMM(e)  (was toYYYYMM(d))",
                "drop column  d",
            ]),
            expected_statements: &["ALTER TABLE b DROP COLUMN `d`"],
        },
        RemovalsTestCase {
            description: "a sampling key using the column stops the plan, as no sink setting changes it",
            rows: SAMPLED,
            removed: &["s"],
            layout: TableLayout {
                order_by: Some(vec!["id".to_owned()]),
                ..TableLayout::default()
            },
            expected: Err(
                "cannot drop column s: the sampling key (intHash32(s)) uses it; keep s in the model, or remove the sampling key yourself",
            ),
            expected_statements: &[],
        },
    ];
    for test_case in test_cases {
        let rows: Vec<Vec<Option<String>>> = test_case
            .rows
            .iter()
            .map(|row| row.iter().map(|value| Some((*value).to_owned())).collect())
            .collect();
        let removed: Vec<String> = test_case
            .removed
            .iter()
            .map(|name| (*name).to_owned())
            .collect();
        let planned = planned_removals(&table_objects(&rows), &removed, &test_case.layout);
        let lines = planned
            .as_ref()
            .map(|changes| {
                changes
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<String>>()
            })
            .map_err(|problems| problems.join("; "));
        let expected = test_case.expected.map(|lines| {
            lines
                .iter()
                .map(|line| (*line).to_owned())
                .collect::<Vec<String>>()
        });
        assert_eq!(
            lines.is_ok(),
            expected.is_ok(),
            "{}: {lines:?}",
            test_case.description
        );
        assert!(
            lines
                .as_ref()
                .err()
                .zip(expected.as_ref().err())
                .is_none_or(|(found, wanted)| found.contains(wanted)),
            "{}: {lines:?}",
            test_case.description
        );
        assert!(
            lines
                .as_ref()
                .ok()
                .zip(expected.as_ref().ok())
                .is_none_or(|(found, wanted)| found == wanted),
            "{}: {lines:?}",
            test_case.description
        );
        let removals: Vec<&Removal> = planned
            .iter()
            .flatten()
            .filter_map(ColumnChange::removal)
            .collect();
        assert_eq!(
            removal_statements("b", &removals),
            test_case.expected_statements,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_sink_key_for_a_build_table_when_rekeying_its_definition_then_only_that_keys_line_changes()
 {
    let test_cases = [
        RekeyedDefinitionTestCase {
            description: "a new sort key, and the primary key following it, replace both lines",
            rekeys: &[(TableKey::Sort, "id"), (TableKey::Primary, "id")],
            expected_keys: "PARTITION BY toYYYYMM(d)\nPRIMARY KEY id\nORDER BY id",
        },
        RekeyedDefinitionTestCase {
            description: "a new partition key leaves the sort and primary keys as they were",
            rekeys: &[(TableKey::Partition, "toYYYYMM(e)")],
            expected_keys: "PARTITION BY toYYYYMM(e)\nPRIMARY KEY (note, id)\nORDER BY (note, id)",
        },
        RekeyedDefinitionTestCase {
            description: "no new key leaves the definition as it is",
            rekeys: &[],
            expected_keys: "PARTITION BY toYYYYMM(d)\nPRIMARY KEY (note, id)\nORDER BY (note, id)",
        },
    ];
    for test_case in test_cases {
        let changes: Vec<ColumnChange> = test_case
            .rekeys
            .iter()
            .map(|(key, to)| ColumnChange::Rekey {
                key: *key,
                from: String::new(),
                to: (*to).to_owned(),
            })
            .chain(std::iter::once(ColumnChange::Remove(Removal::Column(
                "note".to_owned(),
            ))))
            .collect();
        assert_eq!(
            rekeyed_definition(KEYED_DEFINITION, &changes),
            KEYED_DEFINITION.replace(KEYS, test_case.expected_keys),
            "{}",
            test_case.description
        );
    }
}
