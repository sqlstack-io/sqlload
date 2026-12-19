use crate::adapters::session::tests::helpers::{
    owned, session_source_folder, session_source_problem, session_source_twice,
    session_source_types,
};
use crate::adapters::session::tests::test_types::{
    SessionSourceFolderTestCase, SessionSourceRefusalTestCase, SessionSourceTestCase,
    SessionSourceTypesTestCase,
};
use crate::column_types::models::Warehouse;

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
            description: "a Snowflake session is refused, naming its kind",
            warehouse: (Warehouse::Snowflake, false),
            connection: "caller",
            expected_problem: Some("a snowflake session can't be read as a source yet"),
        },
        SessionSourceRefusalTestCase {
            description: "a BigQuery session is refused, naming its kind",
            warehouse: (Warehouse::BigQuery, false),
            connection: "caller",
            expected_problem: Some("a bigquery session can't be read as a source yet"),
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
