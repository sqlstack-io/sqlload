use crate::adapters::session::tests::clickhouse_sink_helpers::{
    clickhouse, failed_as, holds_in_order, named_sink_plan, sink_outcome,
};
use crate::adapters::session::tests::test_types::{
    ClickHouseSinkRun, ClickHouseSinkTestCase, NamedSinkPlanTestCase,
};

/// A serving table another tool made with a `Date` partition and sort key, millisecond timestamps with and without a time zone, and a projection sorted by one of them.
const TIMES_TABLE: &[&str] = &[
    "CREATE TABLE serving.orders (id Int64, day Date, seen_at Nullable(DateTime64(3)), seen_utc DateTime64(3, 'UTC'), PROJECTION by_at (SELECT * ORDER BY seen_at)) ENGINE = MergeTree PARTITION BY toYYYYMM(day) ORDER BY (day, id)",
    "INSERT INTO serving.orders VALUES (0, '2020-01-01', '2020-01-01 00:00:00.000', '2020-01-01 00:00:00.000')",
];

/// The model's query over the source's orders.
const TIMES_SQL: &str = "SELECT id, day, seen_at, seen_utc FROM orders";

/// A first run loading a date and whole-millisecond timestamps.
const TIMES_LOADED: ClickHouseSinkRun = ClickHouseSinkRun {
    change: "CREATE OR REPLACE TABLE orders AS SELECT 1::BIGINT AS id, DATE '2026-01-01' AS day, TIMESTAMP '2026-01-01 10:00:00.123' AS seen_at, TIMESTAMPTZ '2026-01-01 10:00:00.456+00' AS seen_utc",
    sql: TIMES_SQL,
    settings: "write_strategy = \"replace\"",
};

/// The rows a first run of [`TIMES_LOADED`] leaves.
const TIMES_ROWS: &str = "1,2026-01-01,2026-01-01 10:00:00.123,2026-01-01 10:00:00.456";

/// The time table's rows by id, `id,day,seen_at,seen_utc`.
const TIMES_QUERY: &str = "SELECT arrayStringConcat(groupArray(row), '; ') FROM (SELECT concat(toString(id), ',', toString(day), ',', ifNull(toString(seen_at), ''), ',', toString(seen_utc)) AS row FROM serving.orders ORDER BY id)";

/// A serving table another tool made, sorted by `k`, with a computed column, a skip index and projections on `note`, and a `SELECT *` projection.
const NOTES_TABLE: &[&str] = &[
    "CREATE TABLE serving.orders (k Int64, note Nullable(String), c Nullable(String), total Int64 MATERIALIZED k * 2, INDEX idx_note note TYPE bloom_filter GRANULARITY 1, PROJECTION by_note (SELECT * ORDER BY note), PROJECTION by_c (SELECT k, c, note ORDER BY c), PROJECTION star (SELECT * ORDER BY c)) ENGINE = MergeTree ORDER BY k",
];

/// The same table sorted by `(note, k)`.
const NOTE_KEYED_TABLE: &[&str] = &[
    "CREATE TABLE serving.orders (k Int64, note Nullable(String), c Nullable(String)) ENGINE = MergeTree ORDER BY (note, k) SETTINGS allow_nullable_key = 1",
];

/// The table sorted by `(note, k)` and partitioned by `k`, which stages a build table's rows unpartitioned.
const NOTE_KEYED_PARTITIONED_TABLE: &[&str] = &[
    "CREATE TABLE serving.orders (k Int64, note Nullable(String), c Nullable(String)) ENGINE = MergeTree PARTITION BY k ORDER BY (note, k) SETTINGS allow_nullable_key = 1",
];

/// The table partitioned by `note`.
const NOTE_PARTITIONED_TABLE: &[&str] = &[
    "CREATE TABLE serving.orders (k Int64, note Nullable(String), c Nullable(String)) ENGINE = MergeTree PARTITION BY note ORDER BY k SETTINGS allow_nullable_key = 1",
];

/// The same table with a column computed from `note`.
const NOTE_COMPUTED_TABLE: &[&str] = &[
    "CREATE TABLE serving.orders (k Int64, note Nullable(String), c Nullable(String), size UInt64 MATERIALIZED length(ifNull(note, ''))) ENGINE = MergeTree ORDER BY k",
];

/// A first run loading `k`, `note` and `c`.
const WITH_NOTE: ClickHouseSinkRun = ClickHouseSinkRun {
    change: "CREATE OR REPLACE TABLE orders AS SELECT * FROM (VALUES (1, 'a', 'x'), (2, 'b', 'y')) t(k, note, c)",
    sql: "SELECT k, note, c FROM orders",
    settings: "write_strategy = \"replace\"",
};

/// A later run whose model no longer has `note`.
const WITHOUT_NOTE: ClickHouseSinkRun = ClickHouseSinkRun {
    change: "SELECT 1",
    sql: "SELECT k, c FROM orders",
    settings: "write_strategy = \"replace\"",
};

/// The notes table's rows by `k`, `k:note:c` (`-` for NULL), or `k:c` once `note` is gone.
const NOTES_QUERY: &str = "SELECT arrayStringConcat(groupArray(row), ',') FROM (SELECT arrayStringConcat(arrayMap(v -> ifNull(v, '-'), [toNullable(toString(k)), COLUMNS('^(note|c)$')]), ':') AS row, k FROM serving.orders ORDER BY k)";

#[test]
fn given_a_clickhouse_table_with_date_and_millisecond_columns_when_a_sink_replaces_it_then_values_it_holds_load_and_others_fail_before_publishing()
 {
    let server = clickhouse().unwrap_or_else(|error| panic!("{error}"));
    let test_cases = [
        ClickHouseSinkTestCase {
            description: "the model's dates and millisecond timestamps load, the table's types, keys and projection as they were",
            setup: TIMES_TABLE,
            runs: &[TIMES_LOADED],
            expected_plan: (&[], &["cannot", "drop"]),
            expected_failure: "",
            expected_rows: TIMES_ROWS,
            expected_shape: "",
        },
        ClickHouseSinkTestCase {
            description: "a date before 1970 fails naming the column and the date, and the old rows stay",
            setup: TIMES_TABLE,
            runs: &[
                TIMES_LOADED,
                ClickHouseSinkRun {
                    change: "UPDATE orders SET day = DATE '1969-12-31'",
                    ..TIMES_LOADED
                },
            ],
            expected_plan: (&[], &[]),
            expected_failure: "day is native(\"Date\") in the table, which holds dates from 1970-01-01 to 2149-06-06 and can't hold 1969-12-31",
            expected_rows: TIMES_ROWS,
            expected_shape: "",
        },
        ClickHouseSinkTestCase {
            description: "a timestamp finer than a millisecond fails by default, and the old rows stay",
            setup: TIMES_TABLE,
            runs: &[
                TIMES_LOADED,
                ClickHouseSinkRun {
                    change: "UPDATE orders SET seen_at = TIMESTAMP '2026-01-01 10:00:00.123456'",
                    ..TIMES_LOADED
                },
            ],
            expected_plan: (&[], &[]),
            expected_failure: "seen_at is native(\"Nullable(DateTime64(3))\") in the table, which holds milliseconds and can't hold 2026-01-01 10:00:00.123456 without cutting its finer digits; set on_sub_millisecond = \"truncate\" to cut them",
            expected_rows: TIMES_ROWS,
            expected_shape: "",
        },
        ClickHouseSinkTestCase {
            description: "a zoned timestamp finer than a millisecond fails too",
            setup: TIMES_TABLE,
            runs: &[
                TIMES_LOADED,
                ClickHouseSinkRun {
                    change: "UPDATE orders SET seen_utc = TIMESTAMPTZ '2026-01-01 10:00:00.456789+00'",
                    ..TIMES_LOADED
                },
            ],
            expected_plan: (&[], &[]),
            expected_failure: "seen_utc is native(\"DateTime64(3, 'UTC')\") in the table, which holds milliseconds",
            expected_rows: TIMES_ROWS,
            expected_shape: "",
        },
        ClickHouseSinkTestCase {
            description: "on_sub_millisecond = \"truncate\" cuts the finer digits",
            setup: TIMES_TABLE,
            runs: &[ClickHouseSinkRun {
                change: "CREATE OR REPLACE TABLE orders AS SELECT 1::BIGINT AS id, DATE '2026-01-01' AS day, TIMESTAMP '2026-01-01 10:00:00.123999' AS seen_at, TIMESTAMPTZ '2026-01-01 10:00:00.456789+00' AS seen_utc",
                settings: "write_strategy = \"replace\"\non_sub_millisecond = \"truncate\"",
                ..TIMES_LOADED
            }],
            expected_plan: (&[], &[]),
            expected_failure: "",
            expected_rows: TIMES_ROWS,
            expected_shape: "",
        },
        ClickHouseSinkTestCase {
            description: "an append by a cursor whose finer digits truncate would cut is refused at plan, and the old rows stay",
            setup: TIMES_TABLE,
            runs: &[
                TIMES_LOADED,
                ClickHouseSinkRun {
                    change: "UPDATE orders SET id = 2, seen_at = TIMESTAMP '2026-01-02 10:00:00.123456'",
                    settings: "write_strategy = \"append\"\ncursor_column = \"seen_at\"\non_sub_millisecond = \"truncate\"",
                    ..TIMES_LOADED
                },
            ],
            expected_plan: (
                &[
                    "cursor_column seen_at loads into the table's native(\"Nullable(DateTime64(3))\") column seen_at, and on_sub_millisecond = \"truncate\" cuts its values, so each append would read again rows it already loaded",
                ],
                &[],
            ),
            expected_failure: "cursor_column seen_at loads into the table's",
            expected_rows: TIMES_ROWS,
            expected_shape: "",
        },
    ];
    for test_case in test_cases {
        let outcome = sink_outcome(&server, &test_case, TIMES_QUERY)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        let (held, absent) = test_case.expected_plan;
        assert_eq!(
            (
                holds_in_order(&outcome.plan, held),
                absent.iter().any(|piece| outcome.plan.contains(piece)),
                failed_as(&outcome.failure, test_case.expected_failure),
                outcome.rows.as_str(),
                outcome.shape.as_str(),
            ),
            (
                true,
                false,
                true,
                test_case.expected_rows,
                outcome.expected_shape.as_str()
            ),
            "{}: {outcome:?}",
            test_case.description
        );
    }
}

#[test]
fn given_a_full_replace_sink_whose_model_drops_a_column_when_it_runs_then_the_table_loses_it_and_what_uses_it_once()
 {
    let server = clickhouse().unwrap_or_else(|error| panic!("{error}"));
    let test_cases = [
        ClickHouseSinkTestCase {
            description: "the column, its index and the projection sorted by it are dropped, the projection listing it is rebuilt without it, and SELECT * is kept",
            setup: NOTES_TABLE,
            runs: &[WITH_NOTE, WITHOUT_NOTE],
            expected_plan: (
                &[
                    "drop index  idx_note  (on note)",
                    "drop projection  by_note  (sorted by note)",
                    "rebuild projection  by_c  (without note)",
                    "drop column  note",
                ],
                &[],
            ),
            expected_failure: "",
            expected_rows: "1:x,2:y",
            expected_shape: "MergeTree sorted by k | k Int64, c Nullable(String), total Int64 |  | by_c: SELECT k, c ORDER BY c, star: SELECT * ORDER BY c",
        },
        ClickHouseSinkTestCase {
            description: "the run after the drop plans none",
            setup: NOTES_TABLE,
            runs: &[WITH_NOTE, WITHOUT_NOTE, WITHOUT_NOTE],
            expected_plan: (&[], &["drop"]),
            expected_failure: "",
            expected_rows: "1:x,2:y",
            expected_shape: "MergeTree sorted by k | k Int64, c Nullable(String), total Int64 |  | by_c: SELECT k, c ORDER BY c, star: SELECT * ORDER BY c",
        },
        ClickHouseSinkTestCase {
            description: "an append keeps the column, as its old rows hold values",
            setup: NOTES_TABLE,
            runs: &[
                WITH_NOTE,
                ClickHouseSinkRun {
                    change: "DELETE FROM orders WHERE k = 1; UPDATE orders SET k = 3",
                    settings: "write_strategy = \"append\"",
                    ..WITHOUT_NOTE
                },
            ],
            expected_plan: (&[], &["drop"]),
            expected_failure: "",
            expected_rows: "1:a:x,2:b:y,3:-:y",
            expected_shape: "",
        },
        ClickHouseSinkTestCase {
            description: "on_schema_change = \"ignore\" keeps the column, as it leaves the table's columns as they are",
            setup: NOTES_TABLE,
            runs: &[
                WITH_NOTE,
                ClickHouseSinkRun {
                    settings: "write_strategy = \"replace\"\non_schema_change = \"ignore\"",
                    ..WITHOUT_NOTE
                },
            ],
            expected_plan: (&[], &["drop"]),
            expected_failure: "",
            expected_rows: "1:-:x,2:-:y",
            expected_shape: "",
        },
        ClickHouseSinkTestCase {
            description: "an enforced contract keeps a column the model still has but doesn't declare",
            setup: NOTES_TABLE,
            runs: &[
                WITH_NOTE,
                ClickHouseSinkRun {
                    settings: "write_strategy = \"replace\"\ncontract = \"enforced\"\ncolumns = { k = \"int\", c = \"text\" }",
                    ..WITH_NOTE
                },
            ],
            expected_plan: (&[], &["drop"]),
            expected_failure: "",
            expected_rows: "1:-:x,2:-:y",
            expected_shape: "",
        },
        ClickHouseSinkTestCase {
            description: "a sort key using the column stops the plan naming it, and the table stays as it was",
            setup: NOTE_KEYED_TABLE,
            runs: &[WITH_NOTE, WITHOUT_NOTE],
            expected_plan: (
                &[
                    "cannot drop column note: the sort key (note, k) uses it; set order_by on the sink without it",
                ],
                &[],
            ),
            expected_failure: "cannot drop column note: the sort key (note, k) uses it",
            expected_rows: "1:a:x,2:b:y",
            expected_shape: "",
        },
        ClickHouseSinkTestCase {
            description: "the sink's own order_by without the column sorts the new table",
            setup: NOTE_KEYED_TABLE,
            runs: &[
                WITH_NOTE,
                ClickHouseSinkRun {
                    settings: "write_strategy = \"replace\"\norder_by = [\"k\"]",
                    ..WITHOUT_NOTE
                },
            ],
            expected_plan: (
                &["new sort key  k  (was (note, k))", "drop column  note"],
                &[],
            ),
            expected_failure: "",
            expected_rows: "1:x,2:y",
            expected_shape: "MergeTree sorted by k | k Int64, c Nullable(String) |  |",
        },
        ClickHouseSinkTestCase {
            description: "a partitioned table re-sorted without the column keeps its partitions",
            setup: NOTE_KEYED_PARTITIONED_TABLE,
            runs: &[
                WITH_NOTE,
                ClickHouseSinkRun {
                    settings: "write_strategy = \"replace\"\norder_by = [\"k\"]",
                    ..WITHOUT_NOTE
                },
            ],
            expected_plan: (
                &["new sort key  k  (was (note, k))", "drop column  note"],
                &[],
            ),
            expected_failure: "",
            expected_rows: "1:x,2:y",
            expected_shape: "MergeTree sorted by k partitioned by k | k Int64, c Nullable(String) |  |",
        },
        ClickHouseSinkTestCase {
            description: "a table partitioned by the column, given one partition by the sink, loses it",
            setup: NOTE_PARTITIONED_TABLE,
            runs: &[
                WITH_NOTE,
                ClickHouseSinkRun {
                    settings: "write_strategy = \"replace\"\npartition_by = \"tuple()\"",
                    ..WITHOUT_NOTE
                },
            ],
            expected_plan: (&["drop column  note"], &[]),
            expected_failure: "",
            expected_rows: "1:x,2:y",
            expected_shape: "MergeTree sorted by k partitioned by tuple() | k Int64, c Nullable(String) |  |",
        },
        ClickHouseSinkTestCase {
            description: "a column ClickHouse computes from the column stops the plan naming it",
            setup: NOTE_COMPUTED_TABLE,
            runs: &[WITH_NOTE, WITHOUT_NOTE],
            expected_plan: (
                &["column size is MATERIALIZED length(ifNull(note, '')), which uses it"],
                &[],
            ),
            expected_failure: "cannot drop column note",
            expected_rows: "1:a:x,2:b:y",
            expected_shape: "",
        },
    ];
    for test_case in test_cases {
        let outcome = sink_outcome(&server, &test_case, NOTES_QUERY)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        let (held, absent) = test_case.expected_plan;
        assert_eq!(
            (
                holds_in_order(&outcome.plan, held),
                absent.iter().any(|piece| outcome.plan.contains(piece)),
                failed_as(&outcome.failure, test_case.expected_failure),
                outcome.rows.as_str(),
                outcome.shape.as_str(),
            ),
            (
                true,
                false,
                true,
                test_case.expected_rows,
                outcome.expected_shape.as_str()
            ),
            "{}: {outcome:?}",
            test_case.description
        );
    }
}

#[test]
fn given_a_replace_sink_planned_from_its_model_column_names_when_the_table_has_others_then_the_plan_names_what_it_drops_without_reading_the_model()
 {
    let server = clickhouse().unwrap_or_else(|error| panic!("{error}"));
    let replace = "write_strategy = \"replace\"";
    let test_cases = [
        NamedSinkPlanTestCase {
            description: "the column, its index and the projection sorted by it drop, and the projection listing it is rebuilt",
            setup: NOTES_TABLE,
            settings: replace,
            names: &["k", "c"],
            expected_plan: (
                &[
                    "drop index  idx_note  (on note)",
                    "drop projection  by_note  (sorted by note)",
                    "rebuild projection  by_c  (without note)",
                    "drop column  note",
                ],
                &["cannot"],
            ),
        },
        NamedSinkPlanTestCase {
            description: "a sort key using the column stops the plan naming it",
            setup: NOTE_KEYED_TABLE,
            settings: replace,
            names: &["k", "c"],
            expected_plan: (&["cannot drop column note", "sort key"], &[]),
        },
        NamedSinkPlanTestCase {
            description: "a partition key using the column stops the plan naming it",
            setup: NOTE_PARTITIONED_TABLE,
            settings: replace,
            names: &["k", "c"],
            expected_plan: (&["cannot drop column note", "partition key"], &[]),
        },
        NamedSinkPlanTestCase {
            description: "the sink's own order_by without the column re-sorts the table",
            setup: NOTE_KEYED_TABLE,
            settings: "write_strategy = \"replace\"\norder_by = [\"k\"]",
            names: &["k", "c"],
            expected_plan: (
                &["new sort key  k  (was (note, k))", "drop column  note"],
                &["cannot"],
            ),
        },
        NamedSinkPlanTestCase {
            description: "the model still has every column, in another case too, so nothing drops",
            setup: NOTES_TABLE,
            settings: replace,
            names: &["K", "note", "c"],
            expected_plan: (&[], &["drop", "rebuild", "cannot"]),
        },
        NamedSinkPlanTestCase {
            description: "a model name the load writes in snake_case keeps the column it loads as",
            setup: &[
                "CREATE TABLE serving.orders (k Int64, order_note Nullable(String)) ENGINE = MergeTree ORDER BY k",
            ],
            settings: replace,
            names: &["k", "OrderNote"],
            expected_plan: (&[], &["drop", "cannot"]),
        },
        NamedSinkPlanTestCase {
            description: "a merge can't plan from names alone, and says so",
            setup: NOTES_TABLE,
            settings: "write_strategy = \"merge\"\nunique_key = [\"k\"]",
            names: &["k", "c"],
            expected_plan: (&["column names alone plan only a full replace"], &["drop"]),
        },
        NamedSinkPlanTestCase {
            description: "a table that doesn't exist yet drops nothing",
            setup: &[],
            settings: replace,
            names: &["k", "c"],
            expected_plan: (&[], &["drop", "cannot"]),
        },
        NamedSinkPlanTestCase {
            description: "an append keeps the column, as its old rows hold values",
            setup: NOTE_KEYED_TABLE,
            settings: "write_strategy = \"append\"",
            names: &["k", "c"],
            expected_plan: (&[], &["drop", "cannot"]),
        },
    ];
    for test_case in test_cases {
        let plan = named_sink_plan(&server, &test_case)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        assert!(
            plan.contains("orders") && !plan.contains("opened the caller's session"),
            "{}: {plan}",
            test_case.description
        );
        assert!(
            holds_in_order(&plan, test_case.expected_plan.0)
                && !test_case
                    .expected_plan
                    .1
                    .iter()
                    .any(|piece| plan.contains(piece)),
            "{}: {plan}",
            test_case.description
        );
    }
}
