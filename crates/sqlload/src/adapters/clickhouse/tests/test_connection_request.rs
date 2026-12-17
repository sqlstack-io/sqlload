use crate::adapters::clickhouse::tests::helpers::connection_request;
use crate::adapters::clickhouse::tests::test_types::ConnectionRequestTestCase;

#[test]
fn given_a_clickhouse_connections_database_and_settings_when_sending_a_statement_then_each_request_carries_them_before_sqlloads_own()
 {
    let test_cases = [
        ConnectionRequestTestCase {
            description: "a connection that sets neither sends only SQLLoad's settings",
            connection: "[connections.ch]\nkind = \"clickhouse\"\nhost = \"127.0.0.1\"\nport = PORT\n",
            expected_outcome: "",
        },
        ConnectionRequestTestCase {
            description: "the database and settings of every kind of value, flags as 1 or 0, with a connect timeout",
            connection: "[connections.ch]\nkind = \"clickhouse\"\nhost = \"127.0.0.1\"\nport = PORT\ndatabase = \"analytics\"\nconnect_timeout = 3\nsettings = { max_threads = 4, log_comment = \"nightly\", use_query_cache = true }\n",
            expected_outcome: "log_comment=nightly&max_threads=4&use_query_cache=1&database=analytics",
        },
        ConnectionRequestTestCase {
            description: "a setting SQLLoad sends itself, set to the same value, is sent once, as SQLLoad's",
            connection: "[connections.ch]\nkind = \"clickhouse\"\nhost = \"127.0.0.1\"\nport = PORT\nsettings = { join_use_nulls = true, session_timezone = \"utc\" }\n",
            expected_outcome: "",
        },
        ConnectionRequestTestCase {
            description: "a setting SQLLoad sends itself, set to another value, is refused when the project is read",
            connection: "[connections.ch]\nkind = \"clickhouse\"\nhost = \"127.0.0.1\"\nport = PORT\nsettings = { mutations_sync = 0 }\n",
            expected_outcome: "settings.mutations_sync = \"0\" overrides a setting SQLLoad runs with (mutations_sync = \"2\")",
        },
        ConnectionRequestTestCase {
            description: "the insert-only setting is SQLLoad's too",
            connection: "[connections.ch]\nkind = \"clickhouse\"\nhost = \"127.0.0.1\"\nport = PORT\nsettings = { async_insert = 1 }\n",
            expected_outcome: "settings.async_insert = \"1\" overrides a setting SQLLoad runs with",
        },
        ConnectionRequestTestCase {
            description: "the statement itself is a request parameter, not a setting",
            connection: "[connections.ch]\nkind = \"clickhouse\"\nhost = \"127.0.0.1\"\nport = PORT\nsettings = { query = \"SELECT 2\" }\n",
            expected_outcome: "settings.query is not a ClickHouse setting but a parameter of the HTTP request",
        },
        ConnectionRequestTestCase {
            description: "a statement parameter could replace one SQLLoad sends, such as a pull's credentials",
            connection: "[connections.ch]\nkind = \"clickhouse\"\nhost = \"127.0.0.1\"\nport = PORT\nsettings = { param_sqlload_key_id = \"k\" }\n",
            expected_outcome: "settings.param_sqlload_key_id is not a ClickHouse setting",
        },
        ConnectionRequestTestCase {
            description: "the HTTP interface's wait for a query's end would override SQLLoad's",
            connection: "[connections.ch]\nkind = \"clickhouse\"\nhost = \"127.0.0.1\"\nport = PORT\nsettings = { http_wait_end_of_query = 0 }\n",
            expected_outcome: "settings.http_wait_end_of_query is not a ClickHouse setting",
        },
        ConnectionRequestTestCase {
            description: "a connect timeout of no seconds is refused",
            connection: "[connections.ch]\nkind = \"clickhouse\"\nhost = \"127.0.0.1\"\nport = PORT\nconnect_timeout = 0\n",
            expected_outcome: "connect_timeout = 0 would let no connection open",
        },
        ConnectionRequestTestCase {
            description: "a table is not a setting's value",
            connection: "[connections.ch]\nkind = \"clickhouse\"\nhost = \"127.0.0.1\"\nport = PORT\nsettings = { max_threads = { a = 1 } }\n",
            expected_outcome: "settings.max_threads must be text, a number or true or false",
        },
    ];
    for test_case in &test_cases {
        let outcome = connection_request(test_case.connection);
        assert!(
            outcome.contains(test_case.expected_outcome)
                && (!test_case.expected_outcome.is_empty() || outcome.is_empty()),
            "{}: {outcome}",
            test_case.description
        );
    }
}
