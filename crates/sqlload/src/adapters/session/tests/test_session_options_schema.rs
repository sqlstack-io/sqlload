use crate::adapters::session::main::session_options_schema::session_options_schema;
use crate::adapters::session::tests::helpers::session_option_applies_to;
use crate::adapters::session::tests::test_types::{
    SessionOptionKeyTestCase, SessionOptionsFileTestCase,
};

/// The committed schema, which callers read for the SQLLoad version they pin.
const SCHEMA_FILE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/src/adapters/session/session_options.schema.json"
);

#[test]
fn given_the_session_option_types_when_exporting_their_schema_then_the_committed_file_is_current() {
    let generated = format!("{:#}\n", session_options_schema());
    let committed = std::fs::read_to_string(SCHEMA_FILE).unwrap_or_default();
    (committed != generated).then(|| {
        std::fs::write(SCHEMA_FILE, &generated)
            .expect("session_options.schema.json is out of date and could not be rewritten")
    });
    let test_cases = [SessionOptionsFileTestCase {
        description: "session_options.schema.json was out of date and is now rewritten; commit it",
        expected_current: true,
    }];
    for test_case in test_cases {
        assert_eq!(
            committed == generated,
            test_case.expected_current,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_connection_kind_s_key_when_reading_the_session_options_schema_then_only_session_keys_are_listed_with_their_loads()
 {
    let schema = session_options_schema();
    let test_cases = [
        SessionOptionKeyTestCase {
            description: "Snowflake's load_method stages every load, a Python table's rows too",
            kind: "snowflake",
            key: "load_method",
            expected_applies_to: Some(&["sources", "python_tables"]),
        },
        SessionOptionKeyTestCase {
            description: "Databricks stages every load's files in its volume",
            kind: "databricks",
            key: "volume",
            expected_applies_to: Some(&["sources", "python_tables"]),
        },
        SessionOptionKeyTestCase {
            description: "MotherDuck's load_method, only local, applies to every load",
            kind: "motherduck",
            key: "load_method",
            expected_applies_to: Some(&["sources", "python_tables"]),
        },
        SessionOptionKeyTestCase {
            description: "Snowflake's auth stays with the caller's own connection",
            kind: "snowflake",
            key: "auth",
            expected_applies_to: None,
        },
        SessionOptionKeyTestCase {
            description: "Databricks' client_secret stays with the caller's own connection",
            kind: "databricks",
            key: "client_secret",
            expected_applies_to: None,
        },
        SessionOptionKeyTestCase {
            description: "MotherDuck's token stays with the caller's own connection",
            kind: "motherduck",
            key: "token",
            expected_applies_to: None,
        },
        SessionOptionKeyTestCase {
            description: "BigQuery's service_account_key stays with the caller's own connection",
            kind: "bigquery",
            key: "service_account_key",
            expected_applies_to: None,
        },
        SessionOptionKeyTestCase {
            description: "ClickHouse's password stays with the caller's own connection",
            kind: "clickhouse",
            key: "password",
            expected_applies_to: None,
        },
        SessionOptionKeyTestCase {
            description: "PostgreSQL's password stays with the caller's own connection",
            kind: "postgres",
            key: "password",
            expected_applies_to: None,
        },
        SessionOptionKeyTestCase {
            description: "DuckDB's database is the caller's connection, not a session option",
            kind: "duckdb",
            key: "database",
            expected_applies_to: None,
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            session_option_applies_to(&schema, test_case.kind, test_case.key),
            test_case
                .expected_applies_to
                .map(|loads| loads.iter().map(|load| (*load).to_owned()).collect()),
            "{}",
            test_case.description
        );
    }
}
