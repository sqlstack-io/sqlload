use std::time::Duration;

use crate::adapters::session::models::Primitive;
use crate::adapters::session::tests::helpers::{
    load_through, loaded, orders_files, owned, planned_lines, rows_at, run_sql,
    session_source_folder, session_source_problem, session_source_project, session_source_twice,
    session_source_types, sink_deliveries, sink_plan, sink_runs, snowflake_source_failure,
    snowflake_source_loads, snowflake_source_refusal,
};
use crate::adapters::session::tests::test_types::{
    DroppedSessionReadTestCase, SessionFolderReplaceTestCase, SessionQueryWidenTestCase,
    SessionSourceFolderTestCase, SessionSourceRefusalTestCase, SessionSourceTestCase,
    SessionSourceTypesTestCase, SinkDeliveryTestCase, SinkPlanTestCase, SinkTrimTestCase,
    SnowflakeFoldedSessionTestCase, SnowflakeSessionCallsTestCase,
    SnowflakeSessionDatabaseTestCase, SnowflakeSessionFailureTestCase,
    SnowflakeSessionSourceTestCase,
};
use crate::column_types::models::Warehouse;
use crate::snowflake_source::tests::helpers::{dropped_session_read, session_reads_in};

/// The rows a sink of the January and February orders loads (see [`sink_deliveries`]), as `id:name`.
const ROWS: &[&str] = &["1:first", "2:second", "3:third", "4:fourth"];

/// The source after its February orders are gone and its newest January order changed.
const ENDS_IN_JANUARY: &str = "DELETE FROM orders WHERE updated_at >= '2026-02-01'; UPDATE orders SET name = 'second changed' WHERE id = 2;";

/// What `plan` says of a sink whose source's newest value a load reads.
const AT_LOAD: &str =
    "at load, trimmed to the source's newest updated_at if the source ends earlier";

/// Why a run fails when the source ends before the sink does.
const ENDS_EARLIER: &str = "the source ends at updated_at 2026-01-31";

/// The rows every case loads first.
const ALL_ROWS: &[&str] = &[
    "1:first:2026-01-30",
    "2:second:2026-01-31",
    "3:third:2026-02-01",
    "4:fourth:2026-02-02",
];

#[test]
fn given_each_write_strategy_when_a_session_source_loads_twice_into_duckdb_then_the_table_holds_what_the_strategy_writes()
 {
    let test_cases = [
        SessionSourceTestCase {
            description: "replace rewrites the table from the source's rows now",
            source: "connection = \"caller\"\ninclude = [\"main.orders\"]\n\n[sources.shop.tables.\"main.orders\"]\nwrite_strategy = \"replace\"",
            change: "DELETE FROM orders WHERE id = 2; INSERT INTO orders VALUES (3, 'third', '2026-01-03 00:00:00');",
            loaded: "raw.shop__orders",
            expected_moved: 2,
            expected_rows: &["1:first", "3:third"],
        },
        SessionSourceTestCase {
            description: "append adds only the rows past the cursor, leaving a row changed below it as it was",
            source: "connection = \"caller\"\ninclude = [\"main.orders\"]\n\n[sources.shop.tables.\"main.orders\"]\nwrite_strategy = \"append\"\ncursor_column = \"updated_at\"",
            change: "UPDATE orders SET name = 'first changed' WHERE id = 1; INSERT INTO orders VALUES (3, 'third', '2026-01-03 00:00:00');",
            loaded: "raw.shop__orders",
            expected_moved: 1,
            expected_rows: &["1:first", "2:second", "3:third"],
        },
        SessionSourceTestCase {
            description: "merge reads from the cursor's maximum, updating rows by key and adding new ones",
            source: "connection = \"caller\"\ninclude = [\"main.orders\"]\n\n[sources.shop.tables.\"main.orders\"]\nwrite_strategy = \"merge\"\ncursor_column = \"updated_at\"\nunique_key = \"id\"",
            change: "UPDATE orders SET name = 'first again', updated_at = '2026-01-04 00:00:00' WHERE id = 1; INSERT INTO orders VALUES (3, 'third', '2026-01-03 00:00:00');",
            loaded: "raw.shop__orders",
            expected_moved: 3,
            expected_rows: &["1:first again", "2:second", "3:third"],
        },
        SessionSourceTestCase {
            description: "delete_insert by replace_key replaces the rows of each key it reads and keeps a key the source no longer holds",
            source: "connection = \"caller\"\ninclude = [\"main.orders\"]\n\n[sources.shop.tables.\"main.orders\"]\nwrite_strategy = \"delete_insert\"\nreplace_key = \"id\"",
            change: "DELETE FROM orders WHERE id = 2; UPDATE orders SET name = 'first again' WHERE id = 1; INSERT INTO orders VALUES (3, 'third', '2026-01-03 00:00:00');",
            loaded: "raw.shop__orders",
            expected_moved: 2,
            expected_rows: &["1:first again", "2:second", "3:third"],
        },
    ];
    for test_case in test_cases {
        let (moved, rows) =
            session_source_twice(test_case.source, test_case.change, test_case.loaded)
                .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        assert_eq!(
            (moved, rows),
            (test_case.expected_moved, owned(test_case.expected_rows)),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_cursor_table_when_a_session_source_loads_again_then_only_rows_past_the_destinations_maximum_cursor_move()
 {
    let test_cases = [
        SessionSourceTestCase {
            description: "a second run with no newer row moves none",
            source: "connection = \"caller\"\ninclude = [\"main.orders\"]\n\n[sources.shop.tables.\"main.orders\"]\nwrite_strategy = \"append\"\ncursor_column = \"updated_at\"",
            change: "SELECT 1;",
            loaded: "raw.shop__orders",
            expected_moved: 0,
            expected_rows: &["1:first", "2:second"],
        },
        SessionSourceTestCase {
            description: "a second run moves the two rows past the maximum, not the row at it nor the one below",
            source: "connection = \"caller\"\ninclude = [\"main.orders\"]\n\n[sources.shop.tables.\"main.orders\"]\nwrite_strategy = \"append\"\ncursor_column = \"updated_at\"",
            change: "INSERT INTO orders VALUES (3, 'third', '2026-01-03 00:00:00'), (4, 'fourth', '2026-01-05 00:00:00'), (5, 'late', '2026-01-01 12:00:00');",
            loaded: "raw.shop__orders",
            expected_moved: 2,
            expected_rows: &["1:first", "2:second", "3:third", "4:fourth"],
        },
        SessionSourceTestCase {
            description: "a merge's lookback reads that far before the maximum, so a row below it moves again",
            source: "connection = \"caller\"\ninclude = [\"main.orders\"]\n\n[sources.shop.tables.\"main.orders\"]\nwrite_strategy = \"merge\"\nunique_key = \"id\"\ncursor_column = \"updated_at\"\nlookback = \"2d\"",
            change: "INSERT INTO orders VALUES (3, 'third', '2026-01-03 00:00:00');",
            loaded: "raw.shop__orders",
            expected_moved: 3,
            expected_rows: &["1:first", "2:second", "3:third"],
        },
    ];
    for test_case in test_cases {
        let (moved, rows) =
            session_source_twice(test_case.source, test_case.change, test_case.loaded)
                .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        assert_eq!(
            (moved, rows),
            (test_case.expected_moved, owned(test_case.expected_rows)),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_query_table_when_a_session_source_loads_it_then_it_reads_the_query_not_the_whole_relation()
 {
    let test_cases = [SessionSourceTestCase {
        description: "a table's sql reads only the rows the query selects",
        source: "connection = \"caller\"\n\n[sources.shop.tables.second_order]\nsql = \"SELECT id, name FROM orders WHERE id = 2\"\nwrite_strategy = \"replace\"",
        change: "INSERT INTO orders VALUES (3, 'third', '2026-01-03 00:00:00');",
        loaded: "raw.shop__second_order",
        expected_moved: 1,
        expected_rows: &["2:second"],
    }];
    for test_case in test_cases {
        let (moved, rows) =
            session_source_twice(test_case.source, test_case.change, test_case.loaded)
                .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        assert_eq!(
            (moved, rows),
            (test_case.expected_moved, owned(test_case.expected_rows)),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_query_tables_column_widened_when_a_session_source_loads_again_then_it_widens_only_as_declared_or_with_auto_widen()
 {
    let test_cases = [
        SessionQueryWidenTestCase {
            description: "a column typed by the query is inferred, so its widening is refused by default, naming the pin and auto_widen, and the table keeps its rows",
            settings: "",
            expected_plan: "id is int in the table but decimal(38,0) in the source; pin the wider type to widen it, for example columns = { id = \"decimal(38,0)\" }, or set auto_widen = true",
            expected_rows: &["1:first", "2:second"],
        },
        SessionQueryWidenTestCase {
            description: "auto_widen widens it in place",
            settings: "auto_widen = true",
            expected_plan: "widen  id int -> decimal(38,0)",
            expected_rows: &["1:first", "2:second", "3:third"],
        },
        SessionQueryWidenTestCase {
            description: "a declared column loads as declared from the first load, so the source's widening leaves nothing to refuse",
            settings: "columns = { id = \"decimal(38,0)\" }",
            expected_plan: "Plan complete",
            expected_rows: &["1:first", "2:second", "3:third"],
        },
    ];
    for test_case in test_cases {
        let folder = tempfile::tempdir().unwrap_or_else(|error| panic!("{error}"));
        let (shop, target) = orders_files(folder.path())
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        let project = session_source_project(
            &target,
            &format!(
                "connection = \"caller\"\n\n[sources.shop.tables.orders_query]\nsql = \"SELECT id, name FROM orders\"\nwrite_strategy = \"replace\"\n{}",
                test_case.settings
            ),
        );
        let first = load_through(&project, &shop, None).and_then(|(outcomes, _)| loaded(outcomes));
        run_sql(
            &shop,
            "CREATE TABLE wide AS SELECT CAST(id AS DECIMAL(38,0)) AS id, name, updated_at FROM orders; DROP TABLE orders; ALTER TABLE wide RENAME TO orders; INSERT INTO orders VALUES (3, 'third', '2026-01-03 00:00:00');",
        )
        .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        let plan = planned_lines(&project, &shop).map(|lines| lines.join("\n"));
        let _ = load_through(&project, &shop, None);
        let rows = rows_at(
            &target,
            "SELECT id, name FROM raw.shop__orders_query ORDER BY id",
        );
        assert_eq!(first, Ok(()), "{}", test_case.description);
        assert!(
            plan.as_deref()
                .is_ok_and(|plan| plan.contains(test_case.expected_plan)),
            "{}: {plan:?}",
            test_case.description
        );
        assert_eq!(
            rows,
            Ok(owned(test_case.expected_rows)),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_session_source_on_another_warehouse_or_an_unattached_connection_when_parsing_then_it_is_refused_by_name()
 {
    let test_cases = [
        SessionSourceRefusalTestCase {
            description: "a DuckDB session is read",
            warehouse: (Warehouse::DuckDb, false),
            connection: "caller",
            expected_problem: None,
        },
        SessionSourceRefusalTestCase {
            description: "a MotherDuck session is read",
            warehouse: (Warehouse::DuckDb, true),
            connection: "caller",
            expected_problem: None,
        },
        SessionSourceRefusalTestCase {
            description: "a Snowflake session is read",
            warehouse: (Warehouse::Snowflake, false),
            connection: "caller",
            expected_problem: None,
        },
        SessionSourceRefusalTestCase {
            description: "a BigQuery session is read",
            warehouse: (Warehouse::BigQuery, false),
            connection: "caller",
            expected_problem: None,
        },
        SessionSourceRefusalTestCase {
            description: "a Databricks session is read",
            warehouse: (Warehouse::Databricks, false),
            connection: "caller",
            expected_problem: None,
        },
        SessionSourceRefusalTestCase {
            description: "a ClickHouse session is refused, naming its kind",
            warehouse: (Warehouse::ClickHouse, false),
            connection: "caller",
            expected_problem: Some("a clickhouse session can't be read as a source yet"),
        },
        SessionSourceRefusalTestCase {
            description: "a Postgres session is refused, naming its kind",
            warehouse: (Warehouse::Postgres, false),
            connection: "caller",
            expected_problem: Some("a postgres session can't be read as a source yet"),
        },
        SessionSourceRefusalTestCase {
            description: "a connection of the project's own is refused by name, as SQLLoad would sign in to it",
            warehouse: (Warehouse::DuckDb, false),
            connection: "shop_file",
            expected_problem: Some(
                "connection \"shop_file\" is a duckdb connection of [connections], not a connection the caller attaches as a session",
            ),
        },
        SessionSourceRefusalTestCase {
            description: "a connection nobody declares or attaches is refused by name",
            warehouse: (Warehouse::DuckDb, false),
            connection: "elsewhere",
            expected_problem: Some(
                "connection \"elsewhere\" is not a connection the caller attaches as a session",
            ),
        },
    ];
    for test_case in test_cases {
        let problem = session_source_problem(test_case.warehouse, test_case.connection);
        assert_eq!(
            problem.is_some(),
            test_case.expected_problem.is_some(),
            "{}: {problem:?}",
            test_case.description
        );
        assert!(
            problem
                .clone()
                .unwrap_or_default()
                .contains(test_case.expected_problem.unwrap_or_default()),
            "{}: {problem:?}",
            test_case.description
        );
    }
}

#[test]
fn given_a_session_source_load_when_it_succeeds_or_fails_then_the_folder_its_session_unloaded_into_is_gone()
 {
    let test_cases = [
        SessionSourceFolderTestCase {
            description: "a load that succeeds removes the folder",
            change: "SELECT 1;",
            settings: "write_strategy = \"replace\"",
            expected_loaded: true,
            expected_folder_left: false,
        },
        SessionSourceFolderTestCase {
            description: "a load that fails after the rows are unloaded, on a repeated key, removes the folder",
            change: "INSERT INTO orders VALUES (3, 'first', '2026-01-03 00:00:00');",
            settings: "write_strategy = \"merge\"\nunique_key = \"name\"\non_duplicate_keys = \"fail\"",
            expected_loaded: false,
            expected_folder_left: false,
        },
    ];
    for test_case in test_cases {
        let outcome = session_source_folder(test_case.change, test_case.settings)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        assert_eq!(
            outcome,
            (test_case.expected_loaded, test_case.expected_folder_left),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_snowflake_session_source_when_loading_then_it_unloads_to_the_user_stage_downloads_through_the_session_and_removes_the_stage_folder()
 {
    let test_cases = [
        SnowflakeSessionSourceTestCase {
            description: "a full read unloads the whole table, downloads it with GET and removes it",
            settings: "write_strategy = \"replace\"",
            served: &[&[
                (1, "first", "2026-01-01 00:00:00"),
                (2, "second", "2026-01-02 00:00:00"),
            ]],
            expected_statements: &[&[
                "COPY INTO @~/sqlload_unload/<run>/ FROM (SELECT \"ID\"::NUMBER(19,0) AS \"SQLLOAD_COLUMN_1\", \"NAME\" AS \"SQLLOAD_COLUMN_2\", DATE_PART(EPOCH_MICROSECOND, \"UPDATED_AT\")::NUMBER(18,0) AS \"SQLLOAD_COLUMN_3\" FROM \"SHOP\".\"ORDERS\") FILE_FORMAT = (TYPE = PARQUET) HEADER = TRUE",
                "GET @~/sqlload_unload/<run>/ file://<folder>/",
                "REMOVE @~/sqlload_unload/<run>/",
            ]],
            expected_rows: &[
                "1:first:2026-01-01 00:00:00",
                "2:second:2026-01-02 00:00:00",
            ],
        },
        SnowflakeSessionSourceTestCase {
            description: "a cursor window's second read unloads only rows past the destination's maximum cursor",
            settings: "write_strategy = \"append\"\ncursor_column = \"updated_at\"",
            served: &[
                &[
                    (1, "first", "2026-01-01 00:00:00"),
                    (2, "second", "2026-01-02 00:00:00"),
                ],
                &[(3, "third", "2026-01-03 00:00:00")],
            ],
            expected_statements: &[
                &[
                    "COPY INTO @~/sqlload_unload/<run>/ FROM (SELECT \"ID\"::NUMBER(19,0) AS \"SQLLOAD_COLUMN_1\", \"NAME\" AS \"SQLLOAD_COLUMN_2\", DATE_PART(EPOCH_MICROSECOND, \"UPDATED_AT\")::NUMBER(18,0) AS \"SQLLOAD_COLUMN_3\" FROM \"SHOP\".\"ORDERS\") FILE_FORMAT = (TYPE = PARQUET) HEADER = TRUE",
                    "GET @~/sqlload_unload/<run>/ file://<folder>/",
                    "REMOVE @~/sqlload_unload/<run>/",
                ],
                &[
                    "COPY INTO @~/sqlload_unload/<run>/ FROM (SELECT \"ID\"::NUMBER(19,0) AS \"SQLLOAD_COLUMN_1\", \"NAME\" AS \"SQLLOAD_COLUMN_2\", DATE_PART(EPOCH_MICROSECOND, \"UPDATED_AT\")::NUMBER(18,0) AS \"SQLLOAD_COLUMN_3\" FROM \"SHOP\".\"ORDERS\" WHERE \"UPDATED_AT\" > '2026-01-02 00:00:00.000000') FILE_FORMAT = (TYPE = PARQUET) HEADER = TRUE",
                    "GET @~/sqlload_unload/<run>/ file://<folder>/",
                    "REMOVE @~/sqlload_unload/<run>/",
                ],
            ],
            expected_rows: &[
                "1:first:2026-01-01 00:00:00",
                "2:second:2026-01-02 00:00:00",
                "3:third:2026-01-03 00:00:00",
            ],
        },
        SnowflakeSessionSourceTestCase {
            description: "a merge's lookback starts its window that far before the maximum",
            settings: "write_strategy = \"merge\"\nunique_key = \"id\"\ncursor_column = \"updated_at\"\nlookback = \"1d\"",
            served: &[
                &[
                    (1, "first", "2026-01-01 00:00:00"),
                    (2, "second", "2026-01-02 00:00:00"),
                ],
                &[
                    (2, "second again", "2026-01-02 00:00:00"),
                    (3, "third", "2026-01-03 00:00:00"),
                ],
            ],
            expected_statements: &[
                &[
                    "COPY INTO @~/sqlload_unload/<run>/ FROM (SELECT \"ID\"::NUMBER(19,0) AS \"SQLLOAD_COLUMN_1\", \"NAME\" AS \"SQLLOAD_COLUMN_2\", DATE_PART(EPOCH_MICROSECOND, \"UPDATED_AT\")::NUMBER(18,0) AS \"SQLLOAD_COLUMN_3\" FROM \"SHOP\".\"ORDERS\") FILE_FORMAT = (TYPE = PARQUET) HEADER = TRUE",
                    "GET @~/sqlload_unload/<run>/ file://<folder>/",
                    "REMOVE @~/sqlload_unload/<run>/",
                ],
                &[
                    "COPY INTO @~/sqlload_unload/<run>/ FROM (SELECT \"ID\"::NUMBER(19,0) AS \"SQLLOAD_COLUMN_1\", \"NAME\" AS \"SQLLOAD_COLUMN_2\", DATE_PART(EPOCH_MICROSECOND, \"UPDATED_AT\")::NUMBER(18,0) AS \"SQLLOAD_COLUMN_3\" FROM \"SHOP\".\"ORDERS\" WHERE \"UPDATED_AT\" >= '2026-01-01 00:00:00.000000') FILE_FORMAT = (TYPE = PARQUET) HEADER = TRUE",
                    "GET @~/sqlload_unload/<run>/ file://<folder>/",
                    "REMOVE @~/sqlload_unload/<run>/",
                ],
            ],
            expected_rows: &[
                "1:first:2026-01-01 00:00:00",
                "2:second again:2026-01-02 00:00:00",
                "3:third:2026-01-03 00:00:00",
            ],
        },
    ];
    for test_case in test_cases {
        let (statements, rows) =
            snowflake_source_loads((test_case.settings, false), test_case.served)
                .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        let expected: Vec<Vec<String>> = test_case
            .expected_statements
            .iter()
            .map(|load| owned(load))
            .collect();
        assert_eq!(
            (statements, rows),
            (expected, owned(test_case.expected_rows)),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_snowflake_session_that_folds_quoted_names_to_upper_case_when_loading_then_every_column_still_loads()
 {
    let test_cases = [
        SnowflakeFoldedSessionTestCase {
            description: "a replace keeps the last load's rows",
            settings: "write_strategy = \"replace\"",
            expected_rows: &["2:second:2026-01-02 00:00:00"],
        },
        SnowflakeFoldedSessionTestCase {
            description: "a merge on a cursor adds the second load's rows",
            settings: "write_strategy = \"merge\"\nunique_key = \"id\"\ncursor_column = \"updated_at\"",
            expected_rows: &[
                "1:first:2026-01-01 00:00:00",
                "2:second:2026-01-02 00:00:00",
            ],
        },
    ];
    for test_case in test_cases {
        let loaded = snowflake_source_loads(
            (test_case.settings, true),
            &[
                &[(1, "first", "2026-01-01 00:00:00")],
                &[(2, "second", "2026-01-02 00:00:00")],
            ],
        )
        .map(|(_, rows)| rows);
        assert_eq!(
            loaded,
            Ok(owned(test_case.expected_rows)),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_snowflake_session_source_read_that_fails_when_loading_then_the_stage_folder_and_the_local_folder_are_removed()
 {
    let test_cases = [
        SnowflakeSessionFailureTestCase {
            description: "a COPY INTO the session refuses still removes the stage folder",
            fail_on: "COPY INTO",
            expected_statements: &[
                "COPY INTO @~/sqlload_unload/<run>/ FROM (SELECT \"ID\"::NUMBER(19,0) AS \"SQLLOAD_COLUMN_1\", \"NAME\" AS \"SQLLOAD_COLUMN_2\", DATE_PART(EPOCH_MICROSECOND, \"UPDATED_AT\")::NUMBER(18,0) AS \"SQLLOAD_COLUMN_3\" FROM \"SHOP\".\"ORDERS\") FILE_FORMAT = (TYPE = PARQUET) HEADER = TRUE",
                "REMOVE @~/sqlload_unload/<run>/",
            ],
        },
        SnowflakeSessionFailureTestCase {
            description: "a GET that fails after the rows are unloaded removes the stage folder and the local folder",
            fail_on: "GET ",
            expected_statements: &[
                "COPY INTO @~/sqlload_unload/<run>/ FROM (SELECT \"ID\"::NUMBER(19,0) AS \"SQLLOAD_COLUMN_1\", \"NAME\" AS \"SQLLOAD_COLUMN_2\", DATE_PART(EPOCH_MICROSECOND, \"UPDATED_AT\")::NUMBER(18,0) AS \"SQLLOAD_COLUMN_3\" FROM \"SHOP\".\"ORDERS\") FILE_FORMAT = (TYPE = PARQUET) HEADER = TRUE",
                "GET @~/sqlload_unload/<run>/ file://<folder>/",
                "REMOVE @~/sqlload_unload/<run>/",
            ],
        },
    ];
    for test_case in test_cases {
        let statements = snowflake_source_failure(test_case.fail_on)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        assert_eq!(
            statements,
            owned(test_case.expected_statements),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_snowflake_session_without_stage_files_when_checking_or_planning_a_session_source_then_it_is_refused_naming_the_call()
 {
    let test_cases = [
        SnowflakeSessionCallsTestCase {
            description: "a session with query_named and stage_files is checked and planned",
            supports: &[Primitive::NamedRows, Primitive::StageFiles],
            expected_problem: None,
        },
        SnowflakeSessionCallsTestCase {
            description: "a session without stage_files is refused by debug and the plan, naming the call",
            supports: &[Primitive::NamedRows],
            expected_problem: Some(
                "a snowflake session is read as a source only when it implements stage_files",
            ),
        },
    ];
    for test_case in test_cases {
        let (checked, planned) = snowflake_source_refusal(test_case.supports)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        for (step, problem) in [("debug", checked), ("plan", planned)] {
            assert_eq!(
                problem.is_some(),
                test_case.expected_problem.is_some(),
                "{} ({step}): {problem:?}",
                test_case.description
            );
            assert!(
                problem
                    .clone()
                    .unwrap_or_default()
                    .contains(test_case.expected_problem.unwrap_or_default()),
                "{} ({step}): {problem:?}",
                test_case.description
            );
        }
    }
}

#[test]
fn given_types_parquet_doesnt_carry_as_read_when_a_session_source_loads_them_then_they_load_exactly_as_a_duckdb_source_loads_them()
 {
    let test_cases = [
        SessionSourceTypesTestCase {
            description: "a UUID loads as its text, and an ENUM as its label",
            columns: "big = \"text\", near = \"text\", span = \"text\", clock = \"text\"",
            select: "id, token, size",
            expected_rows: Some(&[
                "1:6f9619ff-8b86-d011-b42d-00c04fc964ff:small",
                "2:00000000-0000-0000-0000-000000000001:large",
            ]),
            expected_error: None,
        },
        SessionSourceTypesTestCase {
            description: "a HUGEINT pinned decimal(38,0), text or int keeps every digit past 2^53",
            columns: "big = \"decimal(38,0)\", near = \"int\", span = \"text\", clock = \"text\"",
            select: "id, big, near",
            expected_rows: Some(&[
                "1:12345678901234567890123456789012345678:9007199254740993",
                "2:-12345678901234567890123456789012345678:-9007199254740993",
            ]),
            expected_error: None,
        },
        SessionSourceTypesTestCase {
            description: "a HUGEINT pinned text loads as its digits",
            columns: "big = \"text\", near = \"text\", span = \"text\", clock = \"text\"",
            select: "id, big, near",
            expected_rows: Some(&[
                "1:12345678901234567890123456789012345678:9007199254740993",
                "2:-12345678901234567890123456789012345678:-9007199254740993",
            ]),
            expected_error: None,
        },
        SessionSourceTypesTestCase {
            description: "an INTERVAL pinned text loads as a duckdb source writes it: its nonzero parts, seconds to nine digits, signed",
            columns: "big = \"text\", near = \"text\", span = \"text\", clock = \"text\"",
            select: "id, span",
            expected_rows: Some(&[
                "1:1 mons 2 days 3 hours 4 mins 5.000007000 secs",
                "2:-36 hours -1.500000000 secs",
            ]),
            expected_error: None,
        },
        SessionSourceTypesTestCase {
            description: "a TIMESTAMP pinned text loads in the text a duckdb source writes, not DuckDB's own",
            columns: "big = \"text\", near = \"text\", span = \"text\", clock = \"text\", stamp = \"text\"",
            select: "id, stamp",
            expected_rows: Some(&["1:2026-01-01T00:00:00", "2:2026-02-03T04:05:06.500"]),
            expected_error: None,
        },
        SessionSourceTypesTestCase {
            description: "an INTERVAL pinned json is refused by the json column it loads into, which both loads write it to in the same text, months and microseconds kept",
            columns: "big = \"text\", near = \"text\", span = \"json\", clock = \"text\"",
            select: "id, span",
            expected_rows: None,
            expected_error: Some(
                "Malformed JSON at byte 2 of input: unexpected content after document.  Input: \"1 mons 2 days 3 hours 4 mins 5.000007000 secs\"",
            ),
        },
        SessionSourceTypesTestCase {
            description: "an INTERVAL pinned uuid is refused by the uuid column it loads into, which both loads write it to in the same text, months and microseconds kept",
            columns: "big = \"text\", near = \"text\", span = \"uuid\", clock = \"text\"",
            select: "id, span",
            expected_rows: None,
            expected_error: Some(
                "Could not convert string '1 mons 2 days 3 hours 4 mins 5.000007000 secs' to UUID",
            ),
        },
        SessionSourceTypesTestCase {
            description: "a TIME WITH TIME ZONE pinned text loads as its time of day without its offset, not moved to UTC",
            columns: "big = \"text\", near = \"text\", span = \"text\", clock = \"text\"",
            select: "id, clock",
            expected_rows: Some(&["1:12:00:00", "2:23:30:00.123456"]),
            expected_error: None,
        },
        SessionSourceTypesTestCase {
            description: "a TIME WITH TIME ZONE pinned time loads as its time of day without its offset, not moved to UTC",
            columns: "big = \"text\", near = \"text\", span = \"text\", clock = \"time\"",
            select: "id, clock",
            expected_rows: Some(&["1:12:00:00", "2:23:30:00.123456"]),
            expected_error: None,
        },
        SessionSourceTypesTestCase {
            description: "a DECIMAL(10,2) pinned to fewer decimal places is refused, not rounded",
            columns: "big = \"text\", near = \"text\", span = \"text\", clock = \"text\", price = \"decimal(10,1)\"",
            select: "id, price",
            expected_rows: None,
            expected_error: Some(
                "holds -2.25, which decimal(10,1) can't hold without losing digits",
            ),
        },
        SessionSourceTypesTestCase {
            description: "a DECIMAL(10,2) pinned int is refused, not rounded",
            columns: "big = \"text\", near = \"text\", span = \"text\", clock = \"text\", price = \"int\"",
            select: "id, price",
            expected_rows: None,
            expected_error: Some("holds 1.20, which int64 can't hold without losing digits"),
        },
    ];
    for test_case in test_cases {
        let (through_session, native) = session_source_types(test_case.columns, test_case.select)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        let refusal = |outcome: Result<Vec<String>, String>| {
            outcome.map_err(|error| {
                test_case
                    .expected_error
                    .filter(|fragment| error.contains(fragment))
                    .map_or(error, str::to_owned)
            })
        };
        assert_eq!(
            (refusal(through_session), refusal(native)),
            (
                test_case
                    .expected_rows
                    .map(owned)
                    .ok_or(test_case.expected_error.unwrap_or_default().to_owned()),
                test_case
                    .expected_rows
                    .map(owned)
                    .ok_or(test_case.expected_error.unwrap_or_default().to_owned())
            ),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_snowflake_session_source_whose_connection_names_a_database_when_loading_then_its_tables_are_found_and_read_in_that_database()
 {
    let test_cases = [
        SnowflakeSessionDatabaseTestCase {
            description: "without a database the session's current one is listed and read, as a snowflake source's own session does",
            database: None,
            expected_statements: &[
                "SHOW TABLES IN DATABASE LIMIT 10000",
                "SHOW VIEWS IN DATABASE LIMIT 10000",
                "DESCRIBE TABLE \"SHOP\".\"ORDERS\"",
                "COPY INTO @~/sqlload_unload/<run>/ FROM (SELECT \"ID\"::NUMBER(19,0) AS \"SQLLOAD_COLUMN_1\", \"NAME\" AS \"SQLLOAD_COLUMN_2\", DATE_PART(EPOCH_MICROSECOND, \"UPDATED_AT\")::NUMBER(18,0) AS \"SQLLOAD_COLUMN_3\" FROM \"SHOP\".\"ORDERS\") FILE_FORMAT = (TYPE = PARQUET) HEADER = TRUE",
            ],
        },
        SnowflakeSessionDatabaseTestCase {
            description: "a plain database is upper-cased and quoted in every listing, description and unload, as a Snowflake target writes it",
            database: Some("analytics"),
            expected_statements: &[
                "SHOW TABLES IN DATABASE \"ANALYTICS\" LIMIT 10000",
                "SHOW VIEWS IN DATABASE \"ANALYTICS\" LIMIT 10000",
                "DESCRIBE TABLE \"ANALYTICS\".\"SHOP\".\"ORDERS\"",
                "COPY INTO @~/sqlload_unload/<run>/ FROM (SELECT \"ID\"::NUMBER(19,0) AS \"SQLLOAD_COLUMN_1\", \"NAME\" AS \"SQLLOAD_COLUMN_2\", DATE_PART(EPOCH_MICROSECOND, \"UPDATED_AT\")::NUMBER(18,0) AS \"SQLLOAD_COLUMN_3\" FROM \"ANALYTICS\".\"SHOP\".\"ORDERS\") FILE_FORMAT = (TYPE = PARQUET) HEADER = TRUE",
            ],
        },
        SnowflakeSessionDatabaseTestCase {
            description: "a database that isn't a plain name is quoted as it is",
            database: Some("Sales Db"),
            expected_statements: &[
                "SHOW TABLES IN DATABASE \"Sales Db\" LIMIT 10000",
                "SHOW VIEWS IN DATABASE \"Sales Db\" LIMIT 10000",
                "DESCRIBE TABLE \"Sales Db\".\"SHOP\".\"ORDERS\"",
                "COPY INTO @~/sqlload_unload/<run>/ FROM (SELECT \"ID\"::NUMBER(19,0) AS \"SQLLOAD_COLUMN_1\", \"NAME\" AS \"SQLLOAD_COLUMN_2\", DATE_PART(EPOCH_MICROSECOND, \"UPDATED_AT\")::NUMBER(18,0) AS \"SQLLOAD_COLUMN_3\" FROM \"Sales Db\".\"SHOP\".\"ORDERS\") FILE_FORMAT = (TYPE = PARQUET) HEADER = TRUE",
            ],
        },
    ];
    for test_case in test_cases {
        let statements = session_reads_in(test_case.database)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        assert_eq!(
            statements,
            owned(test_case.expected_statements),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_snowflake_session_source_read_when_it_is_dropped_before_it_finishes_then_its_stage_folder_is_still_removed()
 {
    let test_cases = [
        DroppedSessionReadTestCase {
            description: "a read dropped during COPY INTO sends REMOVE only once COPY INTO has returned, never while it runs",
            copy_stall_ms: 3_000,
            get_stall_ms: 0,
            drop_after_ms: 1_000,
            expected_running: true,
            expected_statements: &[
                "COPY INTO @~/sqlload_unload/<run>/",
                "returned COPY INTO",
                "REMOVE @~/sqlload_unload/<run>/",
            ],
        },
        DroppedSessionReadTestCase {
            description: "a read dropped while the session downloads its files sends REMOVE only once the download has returned",
            copy_stall_ms: 0,
            get_stall_ms: 3_000,
            drop_after_ms: 1_000,
            expected_running: true,
            expected_statements: &[
                "COPY INTO @~/sqlload_unload/<run>/",
                "returned COPY INTO",
                "GET @~/sqlload_unload/<run>/ file://<folder>/",
                "returned GET",
                "REMOVE @~/sqlload_unload/<run>/",
            ],
        },
        DroppedSessionReadTestCase {
            description: "a read that finishes sends exactly one REMOVE over the whole run",
            copy_stall_ms: 0,
            get_stall_ms: 0,
            drop_after_ms: 30_000,
            expected_running: false,
            expected_statements: &[
                "COPY INTO @~/sqlload_unload/<run>/",
                "returned COPY INTO",
                "GET @~/sqlload_unload/<run>/ file://<folder>/",
                "returned GET",
                "REMOVE @~/sqlload_unload/<run>/",
            ],
        },
    ];
    for test_case in test_cases {
        let (running, statements) = dropped_session_read((
            Duration::from_millis(test_case.copy_stall_ms),
            Duration::from_millis(test_case.get_stall_ms),
            Duration::from_millis(test_case.drop_after_ms),
        ))
        .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        assert_eq!(
            (running, statements),
            (
                test_case.expected_running,
                owned(test_case.expected_statements)
            ),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_session_source_replacing_files_in_a_folder_when_it_loads_again_then_its_rows_count_and_only_an_empty_read_is_refused()
 {
    let test_cases = [
        SessionFolderReplaceTestCase {
            description: "rows written to files count as read, so a second replace loads them",
            settings: "",
            change: "SELECT 1;",
            expected_outcome: Ok(2),
        },
        SessionFolderReplaceTestCase {
            description: "an empty read would remove the folder's files, so it is refused",
            settings: "",
            change: "DELETE FROM orders;",
            expected_outcome: Err("the session's query returned no rows"),
        },
        SessionFolderReplaceTestCase {
            description: "allow_empty lets an empty read replace the folder's files",
            settings: "allow_empty = true",
            change: "DELETE FROM orders;",
            expected_outcome: Ok(0),
        },
    ];
    for test_case in test_cases {
        let folder = tempfile::tempdir().expect("folder");
        let (shop, _) = orders_files(folder.path()).expect("orders");
        let project = format!(
            "default_target = \"lake\"\n\n[connections.out]\nkind = \"filesystem\"\nroot = {root:?}\n\n[targets.lake]\nconnection = \"out\"\n\n[sources.shop]\nkind = \"session\"\nconnection = \"caller\"\ninclude = [\"main.orders\"]\n\n[sources.shop.tables.\"main.orders\"]\nwrite_strategy = \"replace\"\n{settings}\n",
            root = folder.path().join("lake").display().to_string(),
            settings = test_case.settings,
        );
        let first = load_through(&project, &shop, None).expect("load 1").0;
        run_sql(&shop, test_case.change).expect("change");
        let second = load_through(&project, &shop, None).expect("load 2").0;

        let outcome = second.into_values().next().expect("one table");
        let found = outcome.as_ref().copied().map_err(|error| {
            test_case
                .expected_outcome
                .err()
                .is_some_and(|fragment| error.contains(fragment))
        });
        assert_eq!(
            (first.values().all(Result::is_ok), found),
            (true, test_case.expected_outcome.map_err(|_| true)),
            "{}: {outcome:?}",
            test_case.description
        );
    }
}

#[test]
fn given_a_cursor_delete_insert_sink_when_its_source_ends_earlier_empties_or_a_window_resyncs_then_it_mirrors_the_source_only_where_allowed()
 {
    let test_cases = [
        SinkTrimTestCase {
            description: "a source that ends earlier fails without allow_empty, naming both ends, and the sink keeps its rows",
            runs: &[
                ("SELECT 1", "", (None, None)),
                (ENDS_IN_JANUARY, "", (None, None)),
            ],
            expected_errors: &["", ENDS_EARLIER],
            expected_reads: &[0, 1],
            expected_rows: ALL_ROWS,
        },
        SinkTrimTestCase {
            description: "with allow_empty it drops the sink's newer rows and replaces the source's newest day, and a repeat run changes nothing",
            runs: &[
                ("SELECT 1", "", (None, None)),
                (ENDS_IN_JANUARY, "allow_empty = true", (None, None)),
                ("SELECT 1", "allow_empty = true", (None, None)),
            ],
            expected_errors: &["", "", ""],
            expected_reads: &[0, 1, 1],
            expected_rows: &["1:first:2026-01-30", "2:second changed:2026-01-31"],
        },
        SinkTrimTestCase {
            description: "a fully empty source never deletes, with or without allow_empty",
            runs: &[
                ("SELECT 1", "", (None, None)),
                ("DELETE FROM orders", "", (None, None)),
                ("SELECT 1", "allow_empty = true", (None, None)),
            ],
            expected_errors: &["", "", ""],
            expected_reads: &[0, 1, 1],
            expected_rows: ALL_ROWS,
        },
        SinkTrimTestCase {
            description: "a February window mirrors the source inside it and leaves January as it was",
            runs: &[
                ("SELECT 1", "", (None, None)),
                (
                    "UPDATE orders SET name = 'third changed' WHERE id = 3; DELETE FROM orders WHERE id = 4; INSERT INTO orders VALUES (5, 'late january', '2026-01-15'); UPDATE orders SET name = 'first changed' WHERE id = 1;",
                    "",
                    (Some("2026-02-01"), Some("2026-02-28")),
                ),
            ],
            expected_errors: &["", ""],
            expected_reads: &[0, 0],
            expected_rows: &[
                "1:first:2026-01-30",
                "2:second:2026-01-31",
                "3:third changed:2026-02-01",
            ],
        },
        SinkTrimTestCase {
            description: "an empty February window fails without allow_empty, and with it empties only February",
            runs: &[
                ("SELECT 1", "", (None, None)),
                (
                    "DELETE FROM orders WHERE updated_at >= '2026-02-01'",
                    "",
                    (Some("2026-02-01"), Some("2026-02-28")),
                ),
                (
                    "SELECT 1",
                    "allow_empty = true",
                    (Some("2026-02-01"), Some("2026-02-28")),
                ),
            ],
            expected_errors: &["", "returned no rows", ""],
            expected_reads: &[0, 0, 0],
            expected_rows: &["1:first:2026-01-30", "2:second:2026-01-31"],
        },
        SinkTrimTestCase {
            description: "--end-cursor alone stays incremental: a source that ends earlier still fails without allow_empty",
            runs: &[
                ("SELECT 1", "", (None, None)),
                (ENDS_IN_JANUARY, "", (None, Some("2026-03-01"))),
            ],
            expected_errors: &["", ENDS_EARLIER],
            expected_reads: &[0, 1],
            expected_rows: ALL_ROWS,
        },
        SinkTrimTestCase {
            description: "--end-cursor alone stays incremental: an empty source never deletes",
            runs: &[
                ("SELECT 1", "", (None, None)),
                ("DELETE FROM orders", "", (None, Some("2026-03-01"))),
            ],
            expected_errors: &["", ""],
            expected_reads: &[0, 1],
            expected_rows: ALL_ROWS,
        },
    ];
    for test_case in test_cases {
        let (errors, reads, rows) = sink_runs(test_case.runs)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        assert_eq!(
            errors.len(),
            test_case.expected_errors.len(),
            "{}",
            test_case.description
        );
        for (error, expected) in errors.iter().zip(test_case.expected_errors) {
            assert_eq!(
                (error.is_empty(), error.contains(expected)),
                (expected.is_empty(), true),
                "{}: {error}",
                test_case.description
            );
        }
        assert_eq!(
            reads, test_case.expected_reads,
            "{}: the first load into an empty sink and a window read no source maximum",
            test_case.description
        );
        assert_eq!(
            rows,
            owned(test_case.expected_rows),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_cursor_delete_insert_sink_whose_source_ends_earlier_when_planning_then_plan_reads_no_source_maximum_and_says_the_load_trims()
 {
    let test_cases = [
        SinkPlanTestCase {
            description: "a source that ends earlier is not read at plan, which says the load trims",
            change: ENDS_IN_JANUARY,
            expected_reads: 0,
            expected_note: AT_LOAD,
        },
        SinkPlanTestCase {
            description: "a source that reaches the sink's newest row plans the same way",
            change: "SELECT 1",
            expected_reads: 0,
            expected_note: AT_LOAD,
        },
    ];
    for test_case in test_cases {
        let (plan, reads) = sink_plan(test_case.change)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        assert_eq!(
            (reads, plan.contains(test_case.expected_note)),
            (test_case.expected_reads, true),
            "{}: {plan}",
            test_case.description
        );
    }
}

#[test]
fn given_a_sink_whose_first_delivery_fails_when_loading_then_no_sink_table_is_left_and_later_deliveries_behave_as_before()
 {
    let test_cases = [
        SinkDeliveryTestCase {
            description: "a replace whose first read fails leaves no table",
            settings: "write_strategy = \"replace\"",
            fails: &[true],
            expected_rows: None,
        },
        SinkDeliveryTestCase {
            description: "an append, which writes rows straight into the table, leaves no table when its first read fails",
            settings: "write_strategy = \"append\"",
            fails: &[true],
            expected_rows: None,
        },
        SinkDeliveryTestCase {
            description: "a merge whose first read fails leaves no table",
            settings: "write_strategy = \"merge\"\nunique_key = \"id\"",
            fails: &[true],
            expected_rows: None,
        },
        SinkDeliveryTestCase {
            description: "a first merge that loads creates the table at its commit",
            settings: "write_strategy = \"merge\"\nunique_key = \"id\"",
            fails: &[false],
            expected_rows: Some(ROWS),
        },
        SinkDeliveryTestCase {
            description: "a first append that loads creates the table before its first rows",
            settings: "write_strategy = \"append\"",
            fails: &[false],
            expected_rows: Some(ROWS),
        },
        SinkDeliveryTestCase {
            description: "a first delivery that fails, then one that loads, creates the table then",
            settings: "write_strategy = \"replace\"",
            fails: &[true, false],
            expected_rows: Some(ROWS),
        },
        SinkDeliveryTestCase {
            description: "a second delivery that fails keeps the first one's rows, as before",
            settings: "write_strategy = \"replace\"",
            fails: &[false, true],
            expected_rows: Some(ROWS),
        },
        SinkDeliveryTestCase {
            description: "an append's second delivery that fails keeps the first one's rows",
            settings: "write_strategy = \"append\"",
            fails: &[false, true],
            expected_rows: Some(ROWS),
        },
    ];
    for test_case in test_cases {
        let (errors, rows) = sink_deliveries(test_case.settings, test_case.fails)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        let failed: Vec<bool> = errors.iter().map(|error| !error.is_empty()).collect();
        assert_eq!(
            (failed, rows),
            (test_case.fails.to_vec(), test_case.expected_rows.map(owned)),
            "{}",
            test_case.description
        );
    }
}
