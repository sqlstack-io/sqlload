#[cfg(feature = "duckdb")]
use crate::loader::tests::helpers::{connected_and_loaded, resolved_and_loaded};
use crate::loader::tests::helpers::{postgres_places, resolved_places};
#[cfg(feature = "duckdb")]
use crate::loader::tests::test_types::{ConnectedDestinationTestCase, ResolvedDestinationTestCase};
use crate::loader::tests::test_types::{ResolvedNameTestCase, SpelledMoveTestCase};

/// A DuckDB target writing schema `raw`.
#[cfg(feature = "duckdb")]
const WAREHOUSE: &str = "connection = \"wh\"\nloader_schema = \"raw\"";

#[cfg(feature = "duckdb")]
#[test]
fn given_a_query_table_when_resolving_its_destination_then_it_names_the_place_a_real_load_writes() {
    let test_cases = [
        ResolvedDestinationTestCase {
            description: "the source's table name template is filled in and snake_cased",
            target: WAREHOUSE,
            source: "",
            table: "",
            expected_place: "raw.shop__daily_orders",
        },
        ResolvedDestinationTestCase {
            description: "a table's name loads in snake_case by default",
            target: WAREHOUSE,
            source: "",
            table: "name = \"Orders\"",
            expected_place: "raw.orders",
        },
        ResolvedDestinationTestCase {
            description: "a table's own naming keeps the source's spelling",
            target: WAREHOUSE,
            source: "",
            table: "name = \"Orders\"\nnaming = \"source\"",
            expected_place: "raw.Orders",
        },
        ResolvedDestinationTestCase {
            description: "a target's naming keeps the source's spelling",
            target: "connection = \"wh\"\nloader_schema = \"raw\"\nnaming = \"source\"",
            source: "",
            table: "name = \"Orders\"",
            expected_place: "raw.Orders",
        },
        ResolvedDestinationTestCase {
            description: "a source's destination_schema wins over the target's loader_schema",
            target: WAREHOUSE,
            source: "destination_schema = \"serving\"",
            table: "name = \"orders\"",
            expected_place: "serving.orders",
        },
        ResolvedDestinationTestCase {
            description: "a files target writes the default {source}/{table}/ folder",
            target: "connection = \"out\"",
            source: "",
            table: "",
            expected_place: "shop/Daily Orders",
        },
        ResolvedDestinationTestCase {
            description: "a files target writes its own path",
            target: "connection = \"out\"\npath = \"exports/{source}_{table}/\"",
            source: "",
            table: "",
            expected_place: "exports/shop_Daily Orders",
        },
        ResolvedDestinationTestCase {
            description: "a source's destination_path wins over the target's path",
            target: "connection = \"out\"\npath = \"exports/{table}/\"",
            source: "destination_path = \"serving/{source}/\"",
            table: "",
            expected_place: "serving/shop",
        },
        ResolvedDestinationTestCase {
            description: "a query table has no schema, so {schema} renders empty",
            target: "connection = \"out\"\npath = \"exports/{schema}{table}/\"",
            source: "",
            table: "",
            expected_place: "exports/Daily Orders",
        },
        ResolvedDestinationTestCase {
            description: "a table's destination_path wins over the target's path",
            target: "connection = \"out\"\npath = \"exports/{table}/\"",
            source: "",
            table: "destination_path = \"serving/orders/\"",
            expected_place: "serving/orders",
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            resolved_and_loaded(&test_case),
            Ok((
                test_case.expected_place.to_owned(),
                test_case.expected_place.to_owned(),
                String::new()
            )),
            "{}",
            test_case.description
        );
    }
}

#[cfg(feature = "duckdb")]
#[test]
fn given_a_warehouse_table_the_source_spells_when_resolving_through_the_connection_then_it_names_the_table_a_real_load_writes()
 {
    let test_cases = [
        ConnectedDestinationTestCase {
            description: "with no such table, the connection changes nothing",
            existing: "",
            table: "name = \"DailyOrders\"",
            expected_resolved: "raw.daily_orders",
            expected_place: "raw.daily_orders",
        },
        ConnectedDestinationTestCase {
            description: "a table under the source's own spelling takes the load, which compile can't see",
            existing: "CREATE SCHEMA raw; CREATE TABLE raw.DailyOrders (id INTEGER);",
            table: "name = \"DailyOrders\"",
            expected_resolved: "raw.daily_orders",
            expected_place: "raw.DailyOrders",
        },
        ConnectedDestinationTestCase {
            description: "a table under the planned name in another case is that table on DuckDB",
            existing: "CREATE SCHEMA raw; CREATE TABLE raw.DAILY_ORDERS (id INTEGER);",
            table: "name = \"DailyOrders\"",
            expected_resolved: "raw.daily_orders",
            expected_place: "raw.DAILY_ORDERS",
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            connected_and_loaded(&test_case),
            Ok((
                test_case.expected_resolved.to_owned(),
                test_case.expected_place.to_owned(),
                test_case.expected_place.to_owned(),
                String::new()
            )),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_query_tables_on_warehouse_targets_when_resolving_destinations_then_naming_database_and_schema_follow_the_loader()
 {
    let test_cases = [
        ResolvedNameTestCase {
            description: "Orders and orders load as one snake_case table",
            project: "default_target = \"pg\"\n[connections.pg]\nkind = \"postgres\"\nhost = \"db\"\ndbname = \"shop\"\nuser = \"loader\"\n[connections.src]\nkind = \"duckdb\"\ndatabase = \"src.duckdb\"\n[targets.pg]\nconnection = \"pg\"\nloader_schema = \"raw\"\n[sources.a]\nkind = \"duckdb\"\nconnection = \"src\"\n[sources.a.tables.a]\nsql = \"SELECT 1\"\nname = \"Orders\"\n[sources.b]\nkind = \"duckdb\"\nconnection = \"src\"\n[sources.b.tables.b]\nsql = \"SELECT 1\"\nname = \"orders\"\n",
            expected_places: &[("shop", "raw", "orders"), ("shop", "raw", "orders")],
        },
        ResolvedNameTestCase {
            description: "a target's database wins over its connection's",
            project: "default_target = \"pg\"\n[connections.pg]\nkind = \"postgres\"\nhost = \"db\"\ndbname = \"shop\"\nuser = \"loader\"\n[connections.src]\nkind = \"duckdb\"\ndatabase = \"src.duckdb\"\n[targets.pg]\nconnection = \"pg\"\nloader_schema = \"raw\"\ndatabase = \"analytics\"\n[sources.a]\nkind = \"duckdb\"\nconnection = \"src\"\n[sources.a.tables.a]\nsql = \"SELECT 1\"\nname = \"orders\"\n",
            expected_places: &[("analytics", "raw", "orders")],
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            resolved_places(&test_case),
            Ok(postgres_places(test_case.expected_places)),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_two_loads_into_one_schema_when_comparing_their_source_spellings_then_either_order_ending_in_one_table_counts()
 {
    let test_cases = [
        SpelledMoveTestCase {
            description: "DailyOrders plans daily_orders, but loads into the dailyorders table the other creates first",
            name: "DailyOrders",
            other: "dailyorders",
            other_target: "pg",
            expected_one_table: true,
        },
        SpelledMoveTestCase {
            description: "the other's table is compared as Postgres stores it, so DAILYORDERS is dailyorders",
            name: "DailyOrders",
            other: "DAILYORDERS",
            other_target: "pg",
            expected_one_table: true,
        },
        SpelledMoveTestCase {
            description: "two spellings alike ignoring case both load into an existing table they match",
            name: "DailyOrders",
            other: "DAilyOrders",
            other_target: "pg",
            expected_one_table: true,
        },
        SpelledMoveTestCase {
            description: "a different name ignoring case shares nothing",
            name: "DailyOrders",
            other: "daily_order",
            other_target: "pg",
            expected_one_table: false,
        },
        SpelledMoveTestCase {
            description: "the same spellings in another schema share nothing",
            name: "DailyOrders",
            other: "dailyorders",
            other_target: "staging",
            expected_one_table: false,
        },
    ];
    for test_case in test_cases {
        let project = format!(
            "default_target = \"pg\"\n[connections.pg]\nkind = \"postgres\"\nhost = \"db\"\ndbname = \"shop\"\nuser = \"loader\"\n[connections.src]\nkind = \"duckdb\"\ndatabase = \"src.duckdb\"\n[targets.pg]\nconnection = \"pg\"\nloader_schema = \"raw\"\n[targets.staging]\nconnection = \"pg\"\nloader_schema = \"staging\"\n[sources.a]\nkind = \"duckdb\"\nconnection = \"src\"\n[sources.a.tables.a]\nsql = \"SELECT 1\"\nname = \"{}\"\n[sources.b]\nkind = \"duckdb\"\nconnection = \"src\"\ndestination = \"{}\"\n[sources.b.tables.b]\nsql = \"SELECT 1\"\nname = \"{}\"\n",
            test_case.name, test_case.other_target, test_case.other
        );
        let parsed = crate::project::main::parse_project::parse_project(&project, &|_| None);
        let found = parsed
            .map_err(|error| error.to_string())
            .and_then(|parsed| {
                crate::loader::main::resolved_destinations::resolved_destinations(&parsed)
            });
        let shared = found.map(|found| {
            [(0, 1), (1, 0)].map(|(left, right)| {
                (found.get(left).zip(found.get(right)))
                    .map(|(left, right)| left.spells_into_one_table(right))
            })
        });
        assert_eq!(
            shared,
            Ok([Some(test_case.expected_one_table); 2]),
            "{}",
            test_case.description
        );
    }
}
